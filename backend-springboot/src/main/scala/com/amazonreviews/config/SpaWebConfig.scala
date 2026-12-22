package com.amazonreviews.config

import java.nio.file.{Files, Paths}

import org.springframework.context.annotation.Configuration
import org.springframework.core.io.FileSystemResource
import org.springframework.stereotype.Controller
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.servlet.config.annotation.{ResourceHandlerRegistry, WebMvcConfigurer}

/**
 * 后端托管前端构建产物：只启动 Spring Boot 即可访问完整界面。
 * 浏览器打开 http://localhost:8085 （无需 Vite :5173 / Docker）。
 *
 * 静态目录：环境变量 FRONTEND_DIST，缺省 ../frontend/vue3-dashboard/dist
 */
@Configuration
class SpaWebConfig extends WebMvcConfigurer {

  val FrontendDist: String = {
    val candidates = Seq(
      sys.env.get("FRONTEND_DIST"),
      Some(Paths.get("..", "frontend", "vue3-dashboard", "dist").toAbsolutePath.normalize.toString),
      Some("D:\\AmazonReviews\\frontend\\vue3-dashboard\\dist")
    ).flatten
    val hit = candidates.find(p => Files.isDirectory(Paths.get(p)))
    hit.getOrElse {
      System.err.println(s"[spa] 前端目录不存在，请先在 frontend/vue3-dashboard 执行 npm run build")
      candidates.head
    }
  }

  override def addResourceHandlers(registry: ResourceHandlerRegistry): Unit = {
    val location = Paths.get(FrontendDist).toUri.toString
    registry.addResourceHandler("/**")
      .addResourceLocations(location)
      .setCachePeriod(0)
  }
}

/** Vue history 路由回退：/api 之外的页面路径返回 index.html */
@Controller
class SpaController {
  @GetMapping(Array("/", "/{page:^(?!api$)[^\\.]+}", "/{page:^(?!api$)[^\\.]+}/{sub:[^\\.]+}"))
  def spa(): String = "forward:/index.html"
}
