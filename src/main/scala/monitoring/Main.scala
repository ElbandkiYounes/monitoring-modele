package monitoring

import scala.concurrent.Await
import scala.concurrent.duration.*

import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.AskPattern.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.util.Timeout

object Main:
  private def routes(compteurs: ActorRef[Compteurs.Commande])(using ActorSystem[?]): Route =
    given Timeout = 3.seconds
    concat(
      path("health")(get(complete("ok"))),
      pathPrefix("compteurs") {
        concat(
          pathEndOrSingleSlash {
            get {
              onSuccess(compteurs.ask(Compteurs.Lister.apply)) { noms =>
                complete(noms.mkString("", "\n", if noms.isEmpty then "" else "\n"))
              }
            }
          },
          path(Segment / "reset") { nom =>
            get {
              onSuccess(compteurs.ask(Compteurs.Reinitialiser(nom, _))) { _ =>
                complete("ok")
              }
            }
          },
          path(Segment) { nom =>
            get {
              onSuccess(compteurs.ask(Compteurs.Incrementer(nom, _))) { valeur =>
                complete(valeur.toString)
              }
            }
          }
        )
      }
    )

  private def guardian(): Behavior[Nothing] =
    Behaviors.setup { ctx =>
      given ActorSystem[?] = ctx.system
      val compteurs = ctx.spawn(Compteurs(), "compteurs")
      Http().newServerAt("0.0.0.0", 8080).bind(routes(compteurs))
      Behaviors.empty
    }

  def main(args: Array[String]): Unit =
    val system = ActorSystem[Nothing](guardian(), "compteurs")
    Await.result(system.whenTerminated, Duration.Inf)
