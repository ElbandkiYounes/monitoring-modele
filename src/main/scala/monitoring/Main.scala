package monitoring

import scala.concurrent.Await
import scala.concurrent.duration.*

import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.{AskPattern, Behaviors}
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.util.Timeout

object Main:
  private def routes(compteur: ActorRef[Compteur.Commande])(using ActorSystem[?]): Route =
    given Timeout = 3.seconds
    import AskPattern.*

    concat(
      path("health")(get(complete("ok"))),
      path("compteur") {
        get {
          onSuccess(compteur.ask(Compteur.Incrementer.apply)) { valeur =>
            complete(valeur.toString)
          }
        }
      },
      path("reset") {
        get {
          onSuccess(compteur.ask(Compteur.Reinitialiser.apply)) {
            complete("ok")
          }
        }
      }
    )

  private def guardian(): Behavior[Nothing] =
    Behaviors.setup { ctx =>
      given ActorSystem[?] = ctx.system
      val compteur = ctx.spawn(Compteur(), "compteur")
      Http().newServerAt("0.0.0.0", 8080).bind(routes(compteur))
      Behaviors.empty
    }

  def main(args: Array[String]): Unit =
    val system = ActorSystem[Nothing](guardian(), "compteur")
    Await.result(system.whenTerminated, Duration.Inf)
