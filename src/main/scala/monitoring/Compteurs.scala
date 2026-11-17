package monitoring

import org.apache.pekko.actor.typed.{ActorRef, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object Compteurs:
  sealed trait Commande
  final case class Incrementer(nom: String, replyTo: ActorRef[Long]) extends Commande
  final case class Reinitialiser(nom: String, replyTo: ActorRef[Unit]) extends Commande
  final case class Lister(replyTo: ActorRef[List[String]]) extends Commande

  def apply(): Behavior[Commande] =
    actif(Map.empty)

  private def actif(compteurs: Map[String, ActorRef[Compteur.Commande]]): Behavior[Commande] =
    Behaviors.receive { (ctx, message) =>
      message match
        case Incrementer(nom, replyTo) =>
          val (compteur, nouveauxCompteurs) = trouverOuCreer(ctx, nom, compteurs)
          compteur ! Compteur.Incrementer(replyTo)
          actif(nouveauxCompteurs)
        case Reinitialiser(nom, replyTo) =>
          val (compteur, nouveauxCompteurs) = trouverOuCreer(ctx, nom, compteurs)
          compteur ! Compteur.Reinitialiser(replyTo)
          actif(nouveauxCompteurs)
        case Lister(replyTo) =>
          replyTo ! compteurs.keys.toList.sorted
          Behaviors.same
    }

  private def trouverOuCreer(
      ctx: org.apache.pekko.actor.typed.scaladsl.ActorContext[Commande],
      nom: String,
      compteurs: Map[String, ActorRef[Compteur.Commande]]
  ): (ActorRef[Compteur.Commande], Map[String, ActorRef[Compteur.Commande]]) =
    compteurs.get(nom) match
      case Some(compteur) => (compteur, compteurs)
      case None =>
        val compteur = ctx.spawn(Compteur(), s"compteur-${nom.replaceAll("[^a-zA-Z0-9_-]", "_")}")
        (compteur, compteurs.updated(nom, compteur))
