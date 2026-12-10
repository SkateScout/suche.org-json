package org.suche.json.junit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import org.junit.jupiter.api.Test;
import org.suche.json.CompactMap;
import org.suche.json.JSONObject;
import org.suche.json.JsonEngine;
import org.suche.json.MetaConfig;
import org.suche.json.junit.JsonTestSuiteTest.T1.MyTimes;

public class JsonTestSuiteTest {
	public sealed interface SealedInterface permits ClassA, ClassB {}
	public record ClassA(String name, int power) implements SealedInterface {}
	public record ClassB(String name, int count, int power) implements SealedInterface {}
	public record ContainerObject(java.util.List<SealedInterface> units) {}

	public record DataEntry(String data) { }

	public record Base64Payload(byte[] data, String Type, int id) { }
	public record Base64Container(byte[] data) { }

	public record T1 (boolean logCategory) {

		public record MyTimes (
				java.time.OffsetDateTime offsetDateTime,
				java.time.LocalDateTime  localDateTime ,
				java.time.ZonedDateTime  zonedDateTime ,
				java.time.LocalDate      localDate     ,
				java.time.LocalTime      localTime     ,
				java.time.Instant        instant
				) { }
	}

	private static final String FIXED_JSON= """
			{"l":{"A":[{"data":"127.001"}],"AAAA":[{"data":"::1"}]}}
			""";

	public static final class MyCacheMax extends ConcurrentHashMap<String, ConcurrentHashMap<String, CopyOnWriteArrayList<DataEntry>>> {
		private static final long serialVersionUID = 1L;

	}

	public static void main(final String[] argc) {
		System.out.println("a "+JsonEngine.of("{\"logCategory\":true}", T1.class));
		System.out.println("C "+JsonEngine.of(FIXED_JSON, JSONObject.class));
		System.out.println("Ca "+JsonEngine.of(FIXED_JSON, MyCacheMax.class));
		System.out.println("MyTimes "+JsonEngine.of("""
				{"offsetDateTime": "2026-10-24T12:23:45.123Z"
				,"localDateTime" : "2026-10-24T14:23:45.123"
				,"zonedDateTime" : "2026-10-24T12:23:45"
				,"localDate"     : "2026-10-24T12:23:45.123456Z"
				,"localTime"     : "2026-10-24T12:23:45.123Z"
				,"instant"       : "2026-10-24T12:23:45.123Z"
				}
				""", MyTimes.class));
		System.out.println("MyTimes "+JsonEngine.of("""
				{"a":{"b":{"c":1}}}
				""", CompactMap.class).getJSONObject("a").getJSONObject("b").getInt("c"));
		final var j = JsonEngine.of("""
				{"alert":{"level":1,"t":"2026-10-22T20:58:38.533Z","type":3}
				,"bat":{"t":"2026-10-25T08:20:00.668Z","v":3}
				,"mac":"DD:DD:DD:DD:DD:DD","name":"WZ","receiverId":-1111111111111
				,"relh":{"t":"2026-10-25T08:20:00.668Z","v":62}
				,"t":"2026-10-25T08:20:00.668Z","temp":{"t":"2026-10-25T08:20:00.668Z","v":19.2}
				}
				""", CompactMap.class);
		final var temp = j.get("temp") instanceof final Map m && m.get("v") instanceof final Number v ? v.doubleValue() : null;

		final var j2 = JsonEngine.of("""
				{"a":{"useRedir":false,"headers":{"Service-Worker-Allowed":"/","Cache-Control":"no-cache, no-store, max-age=0, must-revalidate"}
				}}
								""", CompactMap.class);
		System.out.println("false === "+j2.optJSONObject("a").optBoolean("useRedir", true));

	}

	@Test
	public void testBase64EdgeCases() {
		final var expectedBytes = "Hallo Base64 World!".getBytes(StandardCharsets.UTF_8);
		final var base64Standard = Base64.getEncoder().encodeToString(expectedBytes);

		// 1. Standard-Base64 mit direkt folgendem Key, der mit 'T' beginnt (Pointer-Overshoot Test)
		final var jsonStandard = """
				{
				  "data": "%s",
				  "Type": "TestType",
				  "id": 42
				}
				""".formatted(base64Standard);

		final var res1 = JsonEngine.of(jsonStandard, Base64Payload.class);
		assertNotNull(res1);
		assertArrayEquals(expectedBytes, res1.data());
		assertEquals("TestType", res1.Type());
		assertEquals(42, res1.id());

		// 3. Leeres Base64-Feld ("")
		final var jsonEmpty = """
				{
				  "data": ""
				}
				""";

		final var res3 = JsonEngine.of(jsonEmpty, Base64Container.class);
		assertNotNull(res3);
		assertArrayEquals(new byte[0], res3.data());

		// 4. Invalides Base64-Zeichen oder unvollständiger Payload
		final var jsonInvalid = """
				{
				  "data": "A===InvalidBase64==="
				}
				""";

		assertThrows(Throwable.class, () -> JsonEngine.of(jsonInvalid, Base64Container.class));
	}

	@Test
	public void testSealedInterfacePolymorphism() {
		final var c0 = JsonEngine.of(FIXED_JSON, MyCacheMax.class);
		final var c1 = c0.get("l");
		final var c2 = c1.get("A");
		final var c3 = c2.get(0);


		final var json = """
				{
				  "units": [
				    { "__class__": "ClassA", "name": "a", "power": 15 },
				    { "__class__": "ClassB", "name": "b", "count": 10, "power": 5 }
				  ]
				}
				""";

		final var info = JsonEngine.of(json, ContainerObject.class);

		assertEquals(2, info.units().size());
		assertEquals(ClassA.class, info.units().get(0).getClass());
		assertEquals(ClassB.class, info.units().get(1).getClass());

		final var unit1 = (ClassA) info.units().get(0);
		assertEquals("a", unit1.name());
		assertEquals(15, unit1.power());

		final var unit2 = (ClassB) info.units().get(1);
		assertEquals("b", unit2.name());
		assertEquals(10, unit2.count());
		assertEquals(5, unit2.power());
	}

	@Test
	public void testNstJsonTestSuite() throws Exception {
		// 1. ZIP-Datei im Temp-Verzeichnis zwischenspeichern (Cache)
		final var zipPath = Paths.get(System.getProperty("java.io.tmpdir"), "JSONTestSuite-master.zip");
		if (!Files.exists(zipPath)) {
			System.out.println("Lade NST JSONTestSuite herunter (einmalig)...");
			// Nutzt java.net.URI, da der URL-Konstruktor in neueren JDKs deprecated ist
			try (var in = URI.create("https://github.com/nst/JSONTestSuite/archive/refs/heads/master.zip").toURL().openStream()) {
				Files.copy(in, zipPath, StandardCopyOption.REPLACE_EXISTING);
			}
			System.out.println("Download abgeschlossen: " + zipPath);
		}

		int passedY = 0, passedN = 0, passedI = 0;
		var failed = 0;
		final var myEngine = JsonEngine.of(MetaConfig.DEFAULT);
		myEngine.maxRecursiveDepth(0);
		// 2. Direktes Streamen aus dem ZIP (Zero-Disk-Extraction)
		try (var zis = new ZipInputStream(Files.newInputStream(zipPath))) {
			while (zis.getNextEntry() instanceof final ZipEntry entry) {
				if (entry.isDirectory()) continue;
				final var name = entry.getName();
				if (!name.contains("/test_parsing/") || !name.endsWith(".json")) continue;
				final var fileName = Paths.get(name).getFileName().toString();
				final var content  = zis.readAllBytes();
				try {
					try(var s = myEngine.jsonInputStream(content)) {
						if(Void.class  == s.readObject(Object.class)) throw new IllegalStateException();
					}

					// Wenn wir hier ankommen, hat der Parser keinen Fehler geworfen (Erfolg)
					if (fileName.startsWith("n_")) {
						System.err.println("FEHLER: Engine hätte ablehnen müssen -> " + fileName);
						failed++;
					} else if (fileName.startsWith("y_")) {
						passedY++;
					} else if (fileName.startsWith("i_")) {
						passedI++;
					}
				} catch (final Throwable e) {
					// Wenn wir hier ankommen, hat der Parser einen Fehler geworfen (Abbruch)
					if (fileName.startsWith("y_")) {
						System.err.println("FEHLER: Engine hätte akzeptieren müssen -> " + fileName + " | Grund: " + e.getMessage());
						e.printStackTrace();
						failed++;
					} else if (fileName.startsWith("n_")) {
						passedN++;
					} else if (fileName.startsWith("i_")) {
						passedI++;
					}
				}
			}
		}

		System.out.println("=========================================");
		System.out.printf("Ergebnisse der NST JSON Test Suite:%n");
		System.out.printf(" Korrekt akzeptiert (y_) : %d%n", passedY);
		System.out.printf(" Korrekt abgelehnt  (n_) : %d%n", passedN);
		System.out.printf(" Implementierungsabh. (i_): %d%n", passedI);
		System.out.println("=========================================");

		assertEquals(0, failed, failed + " Tests sind fehlgeschlagen! Siehe Konsolenausgabe für Details.");
	}
}