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

package org.apache.spark.sql

import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class UnwrapDateTruncInComparisonEndToEndSuite extends QueryTest with SharedSparkSession {

  test("trunc and date_trunc compared with a literal are pushed down as a range") {
    withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
        SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "true") {
      withTempPath { path =>
        sql("""SELECT * FROM VALUES
          |  (1, date'2020-02-29', timestamp_ltz'2020-02-29 23:59:59.999999'),
          |  (2, date'2020-03-01', timestamp_ltz'2020-03-01 00:00:00'),
          |  (3, date'2020-03-31', timestamp_ltz'2020-03-31 23:59:59.999999'),
          |  (4, date'2020-04-01', timestamp_ltz'2020-04-01 00:00:00'),
          |  (5, null, null) AS t(id, d, ts)""".stripMargin)
          .write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)

        for {
          c <- Seq("d", "ts")
          trunc <- Seq(s"trunc($c, 'MM')", s"date_trunc('MM', $c)")
        } {
          val eq = df.where(s"$trunc = '2020-03-01'").select("id")
          checkAnswer(eq, Seq(Row(2), Row(3)))
          checkAnswer(stripSparkFilter(eq), Seq(Row(2), Row(3)))
        }
      }
    }
  }

  test("rows are not lost if java.sql types cannot represent a bound of the range") {
    withSQLConf(
        SQLConf.DATETIME_JAVA8API_ENABLED.key -> "false",
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS",
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
      withTempPath { path =>
        sql("SELECT date'1582-10-12' AS d, timestamp_ltz'1582-10-12 01:00:00' AS ts")
          .write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        checkAnswer(df.where("trunc(d, 'WEEK') = '1582-10-11'").selectExpr("1"), Row(1))
        checkAnswer(df.where("date_trunc('WEEK', ts) = '1582-10-11'").selectExpr("1"), Row(1))
      }
    }
  }

  test("date_trunc is not rewritten when midnight is repeated") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Havana") {
      withTempPath { path =>
        sql("""SELECT timestamp_seconds(s) AS ts, date_trunc('DAY', timestamp_seconds(s)) AS day
          |FROM VALUES (1604203200), (1604206800), (1604250000) AS t(s)""".stripMargin)
          .write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        Seq("timestamp_seconds(1604203200)", "timestamp_seconds(1604206800)").foreach { midnight =>
          checkAnswer(
            df.where(s"date_trunc('DAY', ts) = $midnight"), df.where(s"day = $midnight"))
        }
      }
    }
  }
}
