package org.suche.json;

// WICHTIG: Muss im Package org.suche.json liegen (src/test/java/org/suche/json/),
// weil JSONString, JSONStringVanilla und JSONStringAddOpens package-private sind.
// Fuer den AddOpens-Provider die Test-JVM mit
//   --add-opens java.base/java.lang=ALL-UNNAMED
// starten (Surefire: argLine), sonst wird nur Vanilla getestet.
//
// Optionale System-Properties:
//   -Dfuzz.seed=123        reproduziert einen Lauf
//   -Dfuzz.iterations=1000000

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

import org.junit.jupiter.api.Test;

import com.alibaba.fastjson2.JSON;
import com.fasterxml.jackson.databind.ObjectMapper;

public class JSONStringFuzzTest {

	private static final long SEED       = Long.getLong("fuzz.seed", System.nanoTime());
	private static final int  ITERATIONS = Integer.getInteger("fuzz.iterations", 200_000);

	/** Kleinster freier Platz im Zielpuffer, ab dem ein Provider Fortschritt garantieren muss. */
	private static final int MIN_ROOM = 32;
	private static final int MAX_ROOM = 130;
	/** Bytes hinter dstLen, die der Encoder nie anfassen darf. */
	private static final int GUARD    = 32;

	private static final ObjectMapper JACKSON = new ObjectMapper();

	// ---------------------------------------------------------------- Provider

	private record P(String name, JSONString.JSONStringProvider impl) { }

	private static List<P> providers() {
		final var l = new ArrayList<P>();
		l.add(new P("vanilla", JSONStringVanilla.INSTANCE));
		if (JSONStringAddOpens.ONCE != null) l.add(new P("addOpens", JSONStringAddOpens.ONCE));
		try {
			final var c = Class.forName("org.suche.json.JSONStringVectorAPI");
			l.add(new P("vectorApi", (JSONString.JSONStringProvider) c.getDeclaredConstructor().newInstance()));
		} catch (final Throwable _) { /* nicht verfuegbar */ }
		System.out.println("JSONString fuzz seed=" + SEED + " providers=" + l.stream().map(P::name).toList());
		return l;
	}

	// ---------------------------------------------------------------- Referenz

	/** Naive Referenz mit denselben Regeln wie die Provider (ungueltige Surrogate -> '?', 0x7F roh). */
	static byte[] reference(final String s) {
		final var out = new ByteArrayOutputStream(s.length() * 6);
		final var hex = "0123456789abcdef";
		for (var i = 0; i < s.length(); i++) {
			final var c = s.charAt(i);
			if (c == '"')       { out.write('\\'); out.write('"'); }
			else if (c == '\\') { out.write('\\'); out.write('\\'); }
			else if (c == '\b') { out.write('\\'); out.write('b'); }
			else if (c == '\f') { out.write('\\'); out.write('f'); }
			else if (c == '\n') { out.write('\\'); out.write('n'); }
			else if (c == '\r') { out.write('\\'); out.write('r'); }
			else if (c == '\t') { out.write('\\'); out.write('t'); }
			else if (c < 0x20)  {
				out.write('\\'); out.write('u'); out.write('0'); out.write('0');
				out.write(hex.charAt(c >> 4)); out.write(hex.charAt(c & 15));
			}
			else if (c < 0x80)  out.write(c);
			else if (c < 0x800) { out.write(0xC0 | c >> 6); out.write(0x80 | c & 0x3F); }
			else if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
				final var cp = Character.toCodePoint(c, s.charAt(++i));
				out.write(0xF0 | cp >> 18);
				out.write(0x80 | cp >> 12 & 0x3F);
				out.write(0x80 | cp >> 6  & 0x3F);
				out.write(0x80 | cp & 0x3F);
			}
			else if (Character.isSurrogate(c)) out.write('?');
			else {
				out.write(0xE0 | c >> 12);
				out.write(0x80 | c >> 6 & 0x3F);
				out.write(0x80 | c & 0x3F);
			}
		}
		return out.toByteArray();
	}

	/** Das, was ein JSON-Parser nach dem Roundtrip zurueckliefern muss. */
	static String sanitized(final String s) {
		final var sb = new StringBuilder(s.length());
		for (var i = 0; i < s.length(); i++) {
			final var c = s.charAt(i);
			if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
				sb.append(c).append(s.charAt(++i));
			} else if (Character.isSurrogate(c)) sb.append('?');
			else sb.append(c);
		}
		return sb.toString();
	}

	// ---------------------------------------------------------------- Treiber

	/**
	 * Simuliert den Aufrufer: Zielpuffer fester Groesse (off + room), nach jedem Chunk wird
	 * "geflusht" und ab off neu begonnen. Prueft Fortschritt, Wertebereiche und Guard-Bereiche.
	 */
	static byte[] drive(final JSONString.JSONStringProvider p, final String s, final int off, final int room, final long salt) {
		final var dstLen = off + room;
		final var dst    = new byte[dstLen + GUARD];
		final var out    = new ByteArrayOutputStream(s.length() + 16);
		var sOff  = 0;
		var calls = 0;
		while (sOff < s.length()) {
			final var sentinel = (byte) ((salt + calls++) * 0x9E3779B1L >>> 24);
			Arrays.fill(dst, sentinel);
			final var r  = p.encodeChunk(s, sOff, s.length(), dst, off, dstLen);
			final var sd = (int) (r >>> 32);
			final var dd = (int) r;
			if (sd <= 0)                         throw new IllegalStateException("kein Fortschritt bei sOff=" + sOff + " room=" + room);
			if (sOff + sd > s.length())          throw new IllegalStateException("sDelta ueberschreitet String: " + sd);
			if (dd < 0 || off + dd > dstLen)     throw new IllegalStateException("dDelta ausserhalb des Puffers: " + dd);
			for (var i = 0; i < off; i++)
				if (dst[i] != sentinel)          throw new IllegalStateException("Schreibzugriff VOR dstOff bei Index " + i);
			for (var i = dstLen; i < dst.length; i++)
				if (dst[i] != sentinel)          throw new IllegalStateException("Schreibzugriff HINTER dstLen bei Index " + i);
			out.write(dst, off, dd);
			sOff += sd;
		}
		return out.toByteArray();
	}

	/** @return null wenn ok, sonst Fehlerbeschreibung */
	private static String verify(final P p, final String s, final int off, final int room, final boolean parse, final long salt) {
		try {
			final var expected = reference(s);
			final var actual   = drive(p.impl(), s, off, room, salt);
			if (!Arrays.equals(expected, actual)) {
				var idx = 0;
				while (idx < Math.min(expected.length, actual.length) && expected[idx] == actual[idx]) idx++;
				return "Ausgabe weicht ab ab Byte " + idx
						+ "\n  expected: " + hex(expected) + "\n  actual:   " + hex(actual);
			}
			if (parse) {
				final var quoted = new byte[actual.length + 2];
				quoted[0] = '"';
				System.arraycopy(actual, 0, quoted, 1, actual.length);
				quoted[quoted.length - 1] = '"';
				final var want = sanitized(s);
				final var j = JACKSON.readValue(quoted, String.class);
				if (!want.equals(j)) return "Jackson liest anderen String zurueck";
				final var f = JSON.parse(quoted);
				if (!want.equals(f)) return "fastjson2 liest anderen String zurueck";
			}
			return null;
		} catch (final Throwable t) {
			return t.toString();
		}
	}

	private static void check(final P p, String s, final int off, final int room, final boolean parse, final long salt) {
		var err = verify(p, s, off, room, parse, salt);
		if (err == null) return;
		// Greedy-Shrinking: Zeichen entfernen, solange der Fehler bleibt
		var changed = true;
		while (changed) {
			changed = false;
			for (var i = 0; i < s.length(); i++) {
				final var t = s.substring(0, i) + s.substring(i + 1);
				final var e = verify(p, t, off, room, parse, salt);
				if (e != null) { s = t; err = e; changed = true; i--; }
			}
		}
		fail("Provider=" + p.name() + " seed=" + SEED + " off=" + off + " room=" + room
				+ "\n  string (minimiert, len=" + s.length() + "): " + escape(s) + "\n  " + err);
	}

	private static String escape(final String s) {
		final var sb = new StringBuilder();
		for (var i = 0; i < s.length(); i++) sb.append(String.format("\\u%04X", (int) s.charAt(i)));
		return sb.toString();
	}

	private static String hex(final byte[] b) {
		final var sb = new StringBuilder();
		for (final var x : b) sb.append(String.format("%02x ", x));
		return sb.toString().trim();
	}

	// ---------------------------------------------------------------- Generator

	private static String randomString(final SplittableRandom r) {
		final var target = switch (r.nextInt(6)) {
		case 0  -> r.nextInt(8);
		case 1  -> r.nextInt(24);
		case 2  -> r.nextInt(70);
		case 3  -> r.nextInt(200);
		default -> r.nextInt(12);
		};
		final var latinOnly = r.nextInt(3) == 0; // dann bleibt String.coder == LATIN1
		final var sb = new StringBuilder();
		while (sb.length() < target) {
			final var roll = r.nextInt(100);
			final int kind;
			if (latinOnly) kind = roll < 55 ? 0 : roll < 65 ? 1 : roll < 75 ? 2 : roll < 78 ? 3 : 4;
			else           kind = roll < 40 ? 0 : roll < 46 ? 1 : roll < 52 ? 2 : roll < 54 ? 3 : roll < 60 ? 4
					: roll < 66 ? 5 : roll < 74 ? 6 : roll < 82 ? 7 : roll < 91 ? 8 : 9;
			final var run = kind == 0 ? 1 + r.nextInt(r.nextBoolean() ? 6 : 40) : 1 + r.nextInt(3);
			for (var k = 0; k < run; k++) {
				switch (kind) {
				case 0 -> { var c = (char) (0x20 + r.nextInt(95)); if (c == '"' || c == '\\') c = 'a'; sb.append(c); }
				case 1 -> sb.append(r.nextBoolean() ? '"' : '\\');
				case 2 -> sb.append((char) r.nextInt(0x20));
				case 3 -> sb.append((char) 0x7F);
				case 4 -> sb.append((char) (0x80 + r.nextInt(0x80)));
				case 5 -> sb.append((char) (0x100 + r.nextInt(0x700)));
				case 6 -> { char c; do { c = (char) (0x800 + r.nextInt(0xF800)); } while (Character.isSurrogate(c)); sb.append(c); }
				case 7 -> sb.appendCodePoint(0x10000 + r.nextInt(0x100000));
				case 8 -> sb.append((char) (0xD800 + r.nextInt(0x400)));
				default -> sb.append((char) (0xDC00 + r.nextInt(0x400)));
				}
			}
		}
		return sb.toString();
	}

	// ---------------------------------------------------------------- Tests

	@Test
	public void fuzzAgainstReference() {
		final var providers = providers();
		final var r = new SplittableRandom(SEED);
		for (var i = 0; i < ITERATIONS; i++) {
			final var s    = randomString(r);
			final var off  = r.nextInt(9);
			final var room = MIN_ROOM + r.nextInt(MAX_ROOM - MIN_ROOM + 1);
			final var parse = (i & 7) == 0; // Jackson/fastjson2-Roundtrip nur auf jedem 8. Fall
			for (final var p : providers) check(p, s, off, room, parse, i);
		}
	}

	/** Jedes einzelne char 0..0xFFFF, umgeben von Praefix/Suffix, die alle SWAR-/Tail-Uebergaenge treffen. */
	@Test
	public void everySingleCharInContext() {
		final var providers = providers();
		final int[] pre   = {0, 1, 3, 4, 9, 17};
		final int[] suf   = {0, 1, 3, 5, 9};
		final int[] rooms = {MIN_ROOM, 45};
		for (var c = 0; c <= 0xFFFF; c++) {
			for (final var pr : pre) for (final var su : suf) {
				final var core = "a".repeat(pr) + (char) c + "a".repeat(su);
				for (final var room : rooms) for (final var p : providers) {
					check(p, core, 0, room, false, c);
					if (c <= 255) check(p, '\u20ac' + core, 0, room, false, c); // erzwingt UTF16-Coder
				}
			}
		}
	}

	/** Surrogat-Sonderfaelle an jeder Fenster-/Chunk-Grenze. */
	@Test
	public void surrogatesAtEveryBoundary() {
		final var providers = providers();
		final var specials = new String[] {
				"\uD83D\uDE00", "\uD800", "\uDC00", "\uD800a", "\uDC00\uD800", "\uD800\uD800\uDC00", "\uDBFF\uDFFF"
		};
		for (final var sp : specials)
			for (var pr = 0; pr <= 40; pr++)
				for (var su = 0; su <= 12; su++)
					for (var room = MIN_ROOM; room <= 80; room++) {
						final var s = "\u20ac" + "a".repeat(pr) + sp + "a".repeat(su);
						for (final var p : providers) check(p, s, 0, room, true, room);
					}
	}

	/** Der echte Einstieg inkl. Provider-Auswahl und Puffer-Wachstum. */
	@Test
	public void buildJsonKeyMatchesReference() {
		final var r = new SplittableRandom(SEED ^ 0xABCDEFL);
		for (var i = 0; i < ITERATIONS / 4; i++) {
			final var s = randomString(r);
			final var wrap = r.nextBoolean();
			final var out = new ByteArrayOutputStream();
			if (wrap) out.write('"');
			out.writeBytes(reference(s));
			if (wrap) { out.write('"'); out.write(':'); }
			final var got = JSONString.buildJsonKey(s, wrap);
			if (!Arrays.equals(out.toByteArray(), got))
				fail("buildJsonKey weicht ab, seed=" + SEED + " wrap=" + wrap + " string=" + escape(s));
		}
	}

	/** Sanity-Check der Referenz selbst gegen den JDK-Encoder fuer wohlgeformte Strings. */
	@Test
	public void referenceMatchesJdkUtf8ForCleanText() {
		final var s = "Gr\u00fc\u00dfe \u20ac \uD83D\uDE00 abc";
		assertArrayEquals(s.getBytes(StandardCharsets.UTF_8), reference(s));
		assertEquals("a\\u0001b", new String(reference("a\u0001b"), StandardCharsets.UTF_8));
	}
}