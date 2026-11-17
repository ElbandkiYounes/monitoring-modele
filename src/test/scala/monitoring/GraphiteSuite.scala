package monitoring

class GraphiteSuite extends munit.FunSuite:

  test("ligne collectd : l'hôte est le premier segment") {
    assertEquals(
      Graphite.parse("srv1.cpu-0.cpu-idle 98.5 1760000000"),
      Some(Mesure("srv1.cpu-0.cpu-idle", "srv1", 98.5, 1760000000L))
    )
  }

  test("ligne Telegraf avec tags : l'hôte vient du tag host") {
    assertEquals(
      Graphite.parse("cpu.usage_idle;cpu=cpu0;host=srv2 97 1760000000\r").map(_.hote),
      Some("srv2")
    )
  }

  test("horodatage flottant accepté") {
    assertEquals(Graphite.parse("a.b 1 1760000000.5").map(_.horodatage), Some(1760000000L))
  }

  test("hôte vide rejeté (un nom d'acteur ne peut pas être vide)") {
    List(".load 1 1760000000", "x;host= 1 1760000000")
      .foreach(l => assertEquals(Graphite.parse(l), None, l))
  }

  test("lignes invalides rejetées") {
    List("", "a.b", "a.b 1", "a.b x 1760000000", "a.b nan 1760000000", "a.b 1 2 3")
      .foreach(l => assertEquals(Graphite.parse(l), None, l))
  }
