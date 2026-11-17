package monitoring

import org.apache.pekko.Done
import org.apache.pekko.actor.typed.{ActorRef, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

/** Un acteur par hôte : garde la dernière valeur de chaque série. */
object Hote:
  sealed trait Commande
  final case class Enregistrer(mesure: Mesure, replyTo: ActorRef[Done]) extends Commande
  final case class Lire(replyTo: ActorRef[Map[String, Mesure]])         extends Commande

  def apply(): Behavior[Commande] = actif(Map.empty)

  private def actif(dernieres: Map[String, Mesure]): Behavior[Commande] =
    Behaviors.receiveMessage {
      case Enregistrer(mesure, replyTo) =>
        replyTo ! Done
        actif(dernieres.updated(mesure.serie, mesure))
      case Lire(replyTo) =>
        replyTo ! dernieres
        Behaviors.same
    }
