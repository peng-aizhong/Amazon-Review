package com.amazonreviews

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.SpringApplication

/**
 * 单模块启动入口（IDE 中直接 Run 本类即可，无需多模块 install）。
 * 结构参照 air-quality-spark：config / controller / entity / service / spark / streaming。
 */
@SpringBootApplication
class AmazonReviewsApplication

object AmazonReviewsApplication {
  def main(args: Array[String]): Unit = {
    SpringApplication.run(classOf[AmazonReviewsApplication], args: _*)
  }
}
