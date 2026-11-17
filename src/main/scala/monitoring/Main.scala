package monitoring

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.jdk.DurationConverters.*
import scala.util.{Failure, Success}

import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior, SupervisorStrategy}
import org.apache.pekko.actor.typed.scaladsl.AskPattern.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.{StatusCodes, Uri}
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.util.Timeout

object Main:

  private def routes(hotes: ActorRef[Hotes.Commande])(using ActorSystem[?]): Route =
    given Timeout = 3.seconds
    concat(
      path("health")(get(complete("ok"))),
      path("hotes") {
        get {
          onSuccess(hotes.ask(Hotes.Lister.apply)) { noms =>
            complete(noms.map(_ + "\n").mkString)
          }
        }
      },
      path("hotes" / Segment) { nom =>
        get {
          onSuccess(hotes.ask[Map[String, Mesure]](Hotes.Lire(nom, _))) { mesures =>
            if mesures.isEmpty then complete(StatusCodes.NotFound)
            else
              complete(
                mesures.values.toList
                  .sortBy(_.serie)
                  .map(m => s"${m.serie} ${BigDecimal(m.valeur).bigDecimal.stripTrailingZeros.toPlainString} ${m.horodatage}\n")
                  .mkString
              )
          }
        }
      }
    )

  private def guardian(): Behavior[Nothing] =
    Behaviors.setup[Nothing] { ctx =>
      given system: ActorSystem[?] = ctx.system
      val conf  = system.settings.config
      // Par défaut, un acteur typé qui lève une exception est arrêté (et ses enfants avec).
      // « resume » ignore le message fautif et garde l'état : la Map et les acteurs Hote.
      val hotes = ctx.spawn(Behaviors.supervise(Hotes()).onFailure[Exception](SupervisorStrategy.resume), "hotes")

      val sondes = conf.getConfig("monitoring.sondes-https")
      for cible <- sondes.getConfigList("cibles").asScala do
        val nom = cible.getString("nom")
        val uri = Uri(cible.getString("url"))
        require(uri.scheme == "https" || uri.scheme == "http", s"URL de sonde invalide : $uri")
        ctx.spawn(
          SondeHttps(nom, uri, sondes.getDuration("intervalle").toScala, sondes.getDuration("delai").toScala, hotes),
          s"sonde-https-${URLEncoder.encode(nom, UTF_8)}"
        )

      val reseau = conf.getConfig("monitoring.sondes-reseau")
      for cible <- reseau.getConfigList("cibles").asScala do
        val nom = cible.getString("nom")
        ctx.spawn(
          SondeReseau(
            nom,
            cible.getString("adresse"),
            Option.when(cible.hasPath("port"))(cible.getInt("port")),
            cible.hasPath("banniere") && cible.getBoolean("banniere"),
            reseau.getDuration("intervalle").toScala,
            reseau.getDuration("delai").toScala,
            hotes
          ),
          s"sonde-reseau-${URLEncoder.encode(nom, UTF_8)}"
        )

      val graphite = conf.getConfig("monitoring.graphite")
      RecepteurGraphite.demarrer(graphite.getString("interface"), graphite.getInt("port"), hotes)

      val http = conf.getConfig("monitoring.http")
      Http().newServerAt(http.getString("interface"), http.getInt("port")).bind(routes(hotes)).onComplete {
        case Success(b) => system.log.info("HTTP en écoute sur {}", b.localAddress)
        case Failure(e) =>
          system.log.error("Échec du bind HTTP, arrêt", e)
          system.terminate()
      }(using system.executionContext)
      Behaviors.empty
    }

  def main(args: Array[String]): Unit =
    // Pas de cache DNS (30 s par défaut), pour tout le processus : sinon les
    // sondes mesureraient le cache au lieu de la résolution. Le résolveur de
    // Pekko suit la même politique. À régler avant toute résolution, car la
    // JVM ne lit ces propriétés qu'une fois.
    java.security.Security.setProperty("networkaddress.cache.ttl", "0")
    java.security.Security.setProperty("networkaddress.cache.negative.ttl", "0")
    ActorSystem[Nothing](guardian(), "monitoring")
