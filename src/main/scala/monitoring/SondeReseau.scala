package monitoring

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.jdk.FutureConverters.*
import scala.util.{Failure, Success}

import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import org.apache.pekko.stream.scaladsl.{Framing, Keep, Sink, Source, Tcp}
import org.apache.pekko.util.ByteString

/** Sonde réseau : sans port, un ping ; avec un port, l'établissement d'une
  * connexion TCP, puis éventuellement la lecture de la bannière (première ligne
  * envoyée par le serveur, ex. `SSH-2.0-…`), après quoi la connexion est fermée.
  */
object SondeReseau:
  sealed trait Commande
  private case object Sonder extends Commande
  /** `mesures` : séries publiées en plus de probe_success ; `detail` : erreur ou bannière. */
  private final case class Resultat(succes: Boolean, mesures: List[(String, Double)], detail: String)
      extends Commande

  def apply(
      nom: String,
      adresse: String,
      port: Option[Int],
      banniere: Boolean,
      intervalle: FiniteDuration,
      delai: FiniteDuration,
      hotes: ActorRef[Hotes.Commande]
  ): Behavior[Commande] =
    // `apply` ne fait qu'assembler ; la logique est dans la classe compagnon.
    Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        ctx.self ! Sonder
        // `new` est obligatoire : sans lui, `SondeReseau(...)` désignerait `apply`.
        new SondeReseau(ctx, timers, nom, adresse, port, banniere, intervalle, delai, hotes).actif(None)
      }
    }

  private val Rtt = """time[=<]([\d.]+) ms""".r.unanchored

  /** Lance `ping` et attend la fin du processus sans bloquer de thread.
    * Depuis la JVM, l'ICMP demande des privilèges : `InetAddress.isReachable`
    * se rabattrait sinon sur une connexion TCP au port 7.
    */
  private def ping(adresse: String, delai: FiniteDuration)(using ExecutionContext): Future[Resultat] =
    val processus = ProcessBuilder("ping", "-n", "-c", "1", "-W", delai.toSeconds.max(1).toString, adresse)
      .redirectErrorStream(true)
      .start()
    processus.onExit().asScala.map { p =>
      val sortie = String(p.getInputStream.readAllBytes(), UTF_8)
      sortie match
        case Rtt(ms) if p.exitValue == 0 => Resultat(true, List("probe_icmp_rtt_seconds" -> (BigDecimal(ms) / 1000).toDouble), "")
        case _                           => Resultat(false, Nil, sortie.linesIterator.filter(_.nonEmpty).toList.last)
    }

  private def tcp(adresse: String, port: Int, banniere: Boolean, delai: FiniteDuration)(using
      system: ActorSystem[?]
  ): Future[Resultat] =
    import system.executionContext
    val debut                = System.nanoTime()
    def secondes(): Double   = (System.nanoTime() - debut) / 1e9
    // On n'envoie rien. Compléter `emission` ferme la connexion (halfClose = false) :
    // sans bannière, on le fait dès la connexion établie ; avec bannière, c'est la
    // réception de la première ligne (ou le délai) qui arrête le flux et ferme.
    val ((emission, connexion), premiereLigne) =
      Source
        .maybe[ByteString]
        .viaMat(
          Tcp(system).outgoingConnection(
            InetSocketAddress.createUnresolved(adresse, port),
            halfClose = false,
            connectTimeout = delai
          )
        )(Keep.both)
        .via(Framing.delimiter(ByteString("\n"), maximumFrameLength = 1024, allowTruncation = true))
        .map(ligne => (ligne.utf8String.trim, secondes()))
        .completionTimeout(delai)
        .toMat(Sink.headOption)(Keep.both)
        .run()

    connexion.map(_ => secondes()).flatMap { duree =>
      val connecte = "probe_tcp_connect_seconds" -> duree
      if !banniere then
        emission.trySuccess(None)
        Future.successful(Resultat(true, List(connecte), ""))
      else
        premiereLigne.map {
          case Some((ligne, s)) => Resultat(true, List(connecte, "probe_tcp_banner_seconds" -> s), ligne)
          case None             => Resultat(false, List(connecte), "connexion fermée sans bannière")
        }
    }

/** Style « hybride » du guide Pekko : les valeurs fixes (contexte, timers,
  * configuration) sont des champs, au lieu d'être capturées par des closures
  * imbriquées dans `setup`. L'état reste fonctionnel : il passe en paramètre
  * des méthodes qui renvoient un `Behavior`, jamais dans un `var`.
  * Comme les closures, la classe ne doit servir que depuis l'acteur :
  * `ctx` n'est pas utilisable depuis un `Future` (d'où `pipeToSelf`).
  */
private class SondeReseau(
    ctx: ActorContext[SondeReseau.Commande],
    timers: TimerScheduler[SondeReseau.Commande],
    nom: String,
    adresse: String,
    port: Option[Int],
    banniere: Boolean,
    intervalle: FiniteDuration,
    delai: FiniteDuration,
    hotes: ActorRef[Hotes.Commande]
):
  import SondeReseau.*

  private given ActorSystem[?]  = ctx.system
  private given ExecutionContext = ctx.executionContext
  private val cible             = port.fold(s"ping $adresse")(p => s"tcp $adresse:$p")

  private def enregistrer(serie: String, valeur: Double): Unit =
    hotes ! Hotes.Enregistrer(Mesure(serie, nom, valeur, Instant.now.getEpochSecond), ctx.system.ignoreRef)

  /** L'état : la dernière bannière lue, pour signaler quand elle change. */
  def actif(derniereBanniere: Option[String]): Behavior[Commande] =
    Behaviors.receiveMessage {
      case Sonder =>
        val mesure = port match
          case None    => ping(adresse, delai)
          case Some(p) => tcp(adresse, p, banniere, delai)
        ctx.pipeToSelf(mesure) {
          case Success(resultat) => resultat
          // La cause utile (refus, nom inconnu…) est l'exception la plus imbriquée.
          case Failure(e) =>
            val cause = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toList.last
            Resultat(false, Nil, cause.toString)
        }
        Behaviors.same

      case Resultat(succes, mesures, detail) =>
        val banniereLue = Option.when(succes && banniere)(detail)
        if !succes then ctx.log.warn("Sonde {} ({}) en échec : {}", nom, cible, detail)
        if banniereLue.isDefined && banniereLue != derniereBanniere then
          ctx.log.info("Sonde {} ({}) : bannière « {} »", nom, cible, detail)
        enregistrer("probe_success", if succes then 1 else 0)
        mesures.foreach(enregistrer)
        timers.startSingleTimer(Sonder, intervalle)
        actif(banniereLue.orElse(derniereBanniere))
    }
