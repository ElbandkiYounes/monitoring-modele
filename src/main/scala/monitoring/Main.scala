package monitoring

import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration.*

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route

object Main:
  private val compteur = AtomicLong(0)

  private val routes: Route =
    concat(
      path("health")(get(complete("ok"))),
      path("compteur") {
        get(complete(compteur.incrementAndGet().toString))
      },
      path("reset") {
        get {
          compteur.set(0)
          complete("ok")
        }
      }
    )

  def main(args: Array[String]): Unit =
    given ActorSystem[Nothing] = ActorSystem[Nothing](Behaviors.empty, "compteur")
    Http().newServerAt("0.0.0.0", 8080).bind(routes)
    scala.concurrent.Await.result(summon[ActorSystem[Nothing]].whenTerminated, Duration.Inf)
