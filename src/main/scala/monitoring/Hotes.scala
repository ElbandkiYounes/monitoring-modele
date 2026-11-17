package monitoring

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8

import org.apache.pekko.Done
import org.apache.pekko.actor.typed.{ActorRef, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

/** Aiguille les mesures vers l'acteur de chaque hôte, créé à la première mesure. */
object Hotes:
  sealed trait Commande
  final case class Enregistrer(mesure: Mesure, replyTo: ActorRef[Done])           extends Commande
  final case class Lister(replyTo: ActorRef[List[String]])                        extends Commande
  final case class Lire(hote: String, replyTo: ActorRef[Map[String, Mesure]])     extends Commande

  def apply(): Behavior[Commande] = actif(Map.empty)

  private def actif(hotes: Map[String, ActorRef[Hote.Commande]]): Behavior[Commande] =
    Behaviors.receive { (ctx, msg) =>
      msg match
        case Enregistrer(mesure, replyTo) =>
          val hote = hotes.getOrElse(
            mesure.hote, {
              ctx.log.info("Nouvel hôte : {}", mesure.hote)
              ctx.spawn(Hote(), URLEncoder.encode(mesure.hote, UTF_8))
            }
          )
          hote ! Hote.Enregistrer(mesure, replyTo)
          actif(hotes.updated(mesure.hote, hote))
        case Lister(replyTo) =>
          replyTo ! hotes.keys.toList.sorted
          Behaviors.same
        case Lire(nom, replyTo) =>
          hotes.get(nom) match
            case Some(hote) => hote ! Hote.Lire(replyTo)
            case None       => replyTo ! Map.empty
          Behaviors.same
    }
