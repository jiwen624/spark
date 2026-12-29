/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.catalyst.optimizer

import java.time.{Duration, LocalDate, LocalDateTime, ZoneId, ZoneOffset}
import java.time.temporal.ChronoUnit

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, LITERAL}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.catalyst.util.DateTimeUtils._
import org.apache.spark.sql.types.{AnyTimestampType, DateType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Rewrites a comparison between `trunc(date, fmt)` or `date_trunc(fmt, ts)` and a literal into a
 * range predicate on the date or timestamp, so that data sources can use it for filter pushdown
 * and data skipping. For example, `trunc(d, 'MM') = DATE'2020-03-01'` becomes
 * `d >= DATE'2020-03-01' AND d < DATE'2020-04-01'`.
 *
 * These comparisons are left unchanged:
 *  - `<=>`.
 *  - `=` if the argument is not a column or a struct field, optionally under casts between date
 *    and timestamp types, because the range would evaluate it twice.
 *  - `=` if the literal is not the start of a unit.
 *  - Ranges that are not within the years 1 to 9999.
 *  - `date_trunc` if a bound of the range is so close to an offset change of the time zone that
 *    its local time is repeated, skipped or not in order with the instants around it.
 *  - Ranges with a bound that `java.sql.Date` or `java.sql.Timestamp` cannot represent, such as
 *    `DATE'1582-10-11'`, because filter pushdown may convert the bounds to these types.
 *
 * The range does not fail for values so close to the minimum date or timestamp that truncating
 * them overflows.
 */
object UnwrapDateTruncInBinaryComparison extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAllPatterns(BINARY_COMPARISON, LITERAL), ruleId) {
    case l: LogicalPlan =>
      l.transformExpressionsUpWithPruning(
        _.containsAllPatterns(BINARY_COMPARISON, LITERAL), ruleId) {
        case e @ BinaryComparison(trunc: TruncInstant, literal: Literal) =>
          unwrapTrunc(e, trunc, literal).getOrElse(e)
        case e @ BinaryComparison(literal: Literal, trunc: TruncInstant) =>
          unwrapTrunc(swap(e), trunc, literal).getOrElse(e)
      }
  }

  private def swap(e: Expression): Expression = e match {
    case GreaterThan(left, right) => LessThan(right, left)
    case GreaterThanOrEqual(left, right) => LessThanOrEqual(right, left)
    case EqualTo(left, right) => EqualTo(right, left)
    case LessThanOrEqual(left, right) => GreaterThanOrEqual(right, left)
    case LessThan(left, right) => GreaterThan(right, left)
    case _ => e
  }

  private def unwrapTrunc(
      e: Expression,
      trunc: TruncInstant,
      literal: Literal): Option[Expression] = (trunc, literal) match {
    case (TruncDate(date, Literal(format: UTF8String, _)), Literal(days: Int, DateType)) =>
      val level = parseTruncLevel(format)
      if (level < MIN_LEVEL_OF_DATE_TRUNC) {
        None
      } else {
        toRange(e, date, LocalDate.ofEpochDay(days).atStartOfDay(), level, None) {
          bound => Literal(bound.toLocalDate.toEpochDay.toInt, DateType)
        }
      }
    case (TruncTimestamp(Literal(format: UTF8String, _), ts, Some(timeZoneId)),
        Literal(micros: Long, TimestampType)) =>
      val level = parseTruncLevel(format)
      if (level <= TRUNC_TO_MICROSECOND) {
        None
      } else {
        val zone = DateTimeUtils.getZoneId(timeZoneId)
        val local = microsToInstant(micros).atZone(zone).toLocalDateTime
        toRange(e, ts, local, level, Some(zone)) {
          bound => Literal(instantToMicros(bound.atZone(zone).toInstant), TimestampType)
        }
      }
    case _ => None
  }

  private def isColumnReference(e: Expression): Boolean = e match {
    case _: Attribute => true
    case GetStructField(child, _, _) => isColumnReference(child)
    case Cast(child, _, _, _) =>
      (child.dataType == DateType || AnyTimestampType.acceptsType(child.dataType)) &&
        isColumnReference(child)
    case _ => false
  }

  private def nextUnit(start: LocalDateTime, level: Int): LocalDateTime = level match {
    case TRUNC_TO_MILLISECOND => start.plus(1, ChronoUnit.MILLIS)
    case TRUNC_TO_SECOND => start.plusSeconds(1)
    case TRUNC_TO_MINUTE => start.plusMinutes(1)
    case TRUNC_TO_HOUR => start.plusHours(1)
    case TRUNC_TO_DAY => start.plusDays(1)
    case TRUNC_TO_WEEK => start.plusWeeks(1)
    case TRUNC_TO_MONTH => start.plusMonths(1)
    case TRUNC_TO_QUARTER => start.plusMonths(3)
    case TRUNC_TO_YEAR => start.plusYears(1)
  }

  private def isAwayFromOffsetChange(bound: LocalDateTime, zone: ZoneId): Boolean = {
    val instant = bound.atZone(zone).toInstant
    // No zone changes its offset by more than one day.
    val limit = instant.plus(2, ChronoUnit.DAYS)
    Iterator.iterate(zone.getRules.nextTransition(instant.minus(2, ChronoUnit.DAYS))) {
      transition => zone.getRules.nextTransition(transition.getInstant)
    }.takeWhile(t => t != null && t.getInstant.isBefore(limit)).forall { t =>
      Duration.between(t.getInstant, instant).abs.compareTo(t.getDuration.abs) > 0
    }
  }

  private def survivesJavaConversion(bound: Literal): Boolean = bound match {
    case Literal(days: Int, DateType) => fromJavaDate(toJavaDate(days)) == days
    case Literal(micros: Long, TimestampType) =>
      fromJavaTimestamp(toJavaTimestamp(micros)) == micros
    case _ => false
  }

  private def toRange(
      e: Expression,
      instant: Expression,
      local: LocalDateTime,
      level: Int,
      zone: Option[ZoneId])(toLiteral: LocalDateTime => Literal): Option[Expression] = {
    if (local.getYear < 1 || local.getYear > 9999) return None
    val start = microsToLocalDateTime(
      truncTimestamp(localDateTimeToMicros(local), level, ZoneOffset.UTC))
    val end = nextUnit(start, level)
    if (end.getYear > 9999 ||
        !zone.forall(z => isAwayFromOffsetChange(start, z) && isAwayFromOffsetChange(end, z))) {
      return None
    }
    val (lower, upper) = (toLiteral(start), toLiteral(end))
    if (!survivesJavaConversion(lower) || !survivesJavaConversion(upper)) return None
    val isStart = local == start
    e match {
      case _: EqualTo if isStart && isColumnReference(instant) =>
        Some(And(GreaterThanOrEqual(instant, lower), LessThan(instant, upper)))
      case _: GreaterThanOrEqual if isStart => Some(GreaterThanOrEqual(instant, lower))
      case _: LessThan if isStart => Some(LessThan(instant, lower))
      case _: GreaterThan | _: GreaterThanOrEqual => Some(GreaterThanOrEqual(instant, upper))
      case _: LessThan | _: LessThanOrEqual => Some(LessThan(instant, upper))
      case _ => None
    }
  }
}
