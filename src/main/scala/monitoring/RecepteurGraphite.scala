package monitoring

import scala.concurrent.duration.*
import scala.util.{Failure, Success}

import org.apache.pekko.actor.typed.{ActorRef, ActorSystem}
import org.apache.pekko.stream.scaladsl.{Flow, Framing, Sink, Source, Tcp}
import org.apache.pekko.stream.typed.scaladsl.ActorFlow
import org.apache.pekko.util.{ByteString, Timeout}

/** Serveur TCP Graphite : chaque ligne reçue devient un message pour l'acteur Hotes.
  *
  * Contre-pression de bout en bout : le flux n'envoie la ligne suivante qu'après
  * l'accusé de réception (`Done`) de l'acteur Hote. Si les acteurs ralentissent,
  * on arrête de lire la socket et c'est TCP qui freine la sonde.
  */
object RecepteurGraphite:

  def demarrer(interface: String, port: Int, hotes: ActorRef[Hotes.Commande])(using
      system: ActorSystem[?]
  ): Unit =
    given Timeout = 5.seconds
    import system.executionContext

    val entree = Flow[ByteString]
      .via(Framing.delimiter(ByteString("\n"), maximumFrameLength = 4096, allowTruncation = true))
      .map(_.utf8String)
      .mapConcat(Graphite.parse)
      .via(ActorFlow.ask(parallelism = 1)(hotes)(Hotes.Enregistrer.apply))
      .to(Sink.ignore)

    // On ne renvoie rien à la sonde ; « Coupled » ferme la connexion quand la sonde a fini.
    val connexion = Flow.fromSinkAndSourceCoupled(entree, Source.maybe[ByteString])

    Tcp(system)
      .bind(interface, port)
      .to(Sink.foreach { c =>
        system.log.info("Connexion Graphite de {}", c.remoteAddress)
        c.handleWith(connexion)
      })
      .run()
      .onComplete {
        case Success(b) => system.log.info("Graphite en écoute sur {}", b.localAddress)
        case Failure(e) =>
          system.log.error("Échec du bind Graphite, arrêt", e)
          system.terminate()
      }
