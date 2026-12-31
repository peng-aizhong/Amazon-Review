package com.amazonreviews

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.SpringApplication


@SpringBootApplication
class AmazonReviewsApplication

object AmazonReviewsApplication {
  def main(args: Array[String]): Unit = {
    SpringApplication.run(classOf[AmazonReviewsApplication], args: _*)
  }
}
