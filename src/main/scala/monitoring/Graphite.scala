package monitoring

/** Une mesure reçue. `serie` est l'identifiant complet (chemin + tags éventuels). */
final case class Mesure(serie: String, hote: String, valeur: Double, horodatage: Long)

/** Protocole Graphite plaintext : `chemin[;tag=val...] valeur horodatage`. */
object Graphite:

  def parse(ligne: String): Option[Mesure] =
    ligne.trim.split(raw"\s+") match
      case Array(serie, valeur, horodatage) =>
        for
          v <- valeur.toDoubleOption
          t <- horodatage.toDoubleOption
          h <- Some(hote(serie)).filter(_.nonEmpty)
        yield Mesure(serie, h, v, t.toLong)
      case _ => None

  /** Le tag `host` s'il existe, sinon le premier segment du chemin. */
  private def hote(serie: String): String =
    val morceaux = serie.split(';')
    morceaux.tail
      .collectFirst { case s"host=$h" => h }
      .getOrElse(morceaux.head.takeWhile(_ != '.'))
