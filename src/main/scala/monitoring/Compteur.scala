package monitoring

import org.apache.pekko.actor.typed.{ActorRef, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object Compteur:
  sealed trait Commande
  final case class Incrementer(replyTo: ActorRef[Long]) extends Commande
  final case class Reinitialiser(replyTo: ActorRef[Unit]) extends Commande

  def apply(): Behavior[Commande] =
    actif(0)

  private def actif(valeur: Long): Behavior[Commande] =
    Behaviors.receiveMessage {
      case Incrementer(replyTo) =>
        val nouvelleValeur = valeur + 1
        replyTo ! nouvelleValeur
        actif(nouvelleValeur)
      case Reinitialiser(replyTo) =>
        replyTo ! ()
        actif(0)
    }
