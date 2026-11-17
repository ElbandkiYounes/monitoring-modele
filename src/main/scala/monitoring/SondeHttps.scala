package monitoring

import java.time.Instant
import java.util.concurrent.TimeoutException

import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.{HttpRequest, Uri}
import org.apache.pekko.http.scaladsl.model.headers.Connection
import org.apache.pekko.pattern.after

/** Sonde façon blackbox : interroge une URL, chronomètre la réponse complète et
  * enregistre le résultat dans Hotes, sous le nom de la cible.
  *
  * La sonde suivante n'est planifiée qu'après le résultat de la précédente :
  * deux requêtes vers la même cible ne se chevauchent jamais.
  */
object SondeHttps:
  sealed trait Commande
  private case object Sonder extends Commande
  private final case class Resultat(statut: Option[Int], erreur: Option[String], duree: FiniteDuration)
      extends Commande

  def apply(
      nom: String,
      uri: Uri,
      intervalle: FiniteDuration,
      delai: FiniteDuration,
      hotes: ActorRef[Hotes.Commande]
  ): Behavior[Commande] =
    Behaviors.setup { ctx =>
      given system: ActorSystem[?] = ctx.system
      import system.executionContext

      // « Connection: close » : chaque sonde ouvre une nouvelle connexion, donc
      // la durée inclut DNS, TCP et TLS, comme blackbox_exporter.
      val requete = HttpRequest(uri = uri, headers = List(Connection("close")))

      def enregistrer(serie: String, valeur: Double): Unit =
        hotes ! Hotes.Enregistrer(Mesure(serie, nom, valeur, Instant.now.getEpochSecond), system.ignoreRef)

      Behaviors.withTimers { timers =>
        ctx.self ! Sonder
        Behaviors.receiveMessage {
          case Sonder =>
            val debut = System.nanoTime()
            val reponse = Http()
              .singleRequest(requete)
              .flatMap(r => r.discardEntityBytes().future.map(_ => r.status.intValue))
            val expiration = after(delai)(Future.failed(TimeoutException(s"pas de réponse en $delai")))
            // Le résultat revient comme un message : l'état de l'acteur n'est
            // jamais touché depuis le thread du Future.
            ctx.pipeToSelf(Future.firstCompletedOf(List(reponse, expiration))) {
              case Success(statut) => Resultat(Some(statut), None, (System.nanoTime() - debut).nanos)
              case Failure(e)      => Resultat(None, Some(e.getMessage), (System.nanoTime() - debut).nanos)
            }
            Behaviors.same

          case Resultat(statut, erreur, duree) =>
            val succes = statut.exists(s => s >= 200 && s < 400)
            if !succes then ctx.log.warn("Sonde {} ({}) en échec : {}", nom, uri, erreur.getOrElse(s"HTTP ${statut.get}"))
            enregistrer("probe_success", if succes then 1 else 0)
            enregistrer("probe_duration_seconds", duree.toMillis / 1000.0)
            enregistrer("probe_http_status_code", statut.getOrElse(0).toDouble)
            timers.startSingleTimer(Sonder, intervalle)
            Behaviors.same
        }
      }
    }
