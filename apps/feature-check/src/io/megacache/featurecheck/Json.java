package io.megacache.featurecheck;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Minimal JSON reader and string escaper; enough for MegaCache responses. */
final class Json {
    private final String text;
    private int position;

    private Json(String text) { this.text = text; }

    static Object parse(String text) {
        Json reader = new Json(text);
        Object value = reader.value();
        reader.whitespace();
        if (reader.position != text.length()) throw reader.failure("trailing data");
        return value;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> object(String text) {
        Object value = parse(text);
        if (!(value instanceof Map)) throw new IllegalArgumentException("expected a JSON object: " + text);
        return (Map<String, Object>) value;
    }

    /** Walks nested objects: {@code at(document, "a", "b")} returns document.a.b or null. */
    static Object at(Object document, String... path) {
        Object current = document;
        for (String name : path) {
            if (!(current instanceof Map)) return null;
            current = ((Map<?, ?>) current).get(name);
        }
        return current;
    }

    static String quote(String value) {
        StringBuilder out = new StringBuilder("\"");
        for (char c : value.toCharArray()) {
            if (c == '"' || c == '\\') out.append('\\').append(c);
            else if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
            else out.append(c);
        }
        return out.append('"').toString();
    }

    private Object value() {
        whitespace();
        if (position >= text.length()) throw failure("unexpected end");
        char c = text.charAt(position);
        if (c == '{') return objectValue();
        if (c == '[') return arrayValue();
        if (c == '"') return stringValue();
        if (text.startsWith("true", position)) { position += 4; return Boolean.TRUE; }
        if (text.startsWith("false", position)) { position += 5; return Boolean.FALSE; }
        if (text.startsWith("null", position)) { position += 4; return null; }
        return numberValue();
    }

    private Map<String, Object> objectValue() {
        Map<String, Object> result = new LinkedHashMap<>();
        position++;
        whitespace();
        if (peek() == '}') { position++; return result; }
        while (true) {
            whitespace();
            String name = stringValue();
            whitespace();
            expect(':');
            result.put(name, value());
            whitespace();
            if (peek() == ',') { position++; continue; }
            expect('}');
            return result;
        }
    }

    private List<Object> arrayValue() {
        List<Object> result = new ArrayList<>();
        position++;
        whitespace();
        if (peek() == ']') { position++; return result; }
        while (true) {
            result.add(value());
            whitespace();
            if (peek() == ',') { position++; continue; }
            expect(']');
            return result;
        }
    }

    private String stringValue() {
        expect('"');
        StringBuilder out = new StringBuilder();
        while (true) {
            if (position >= text.length()) throw failure("unterminated string");
            char c = text.charAt(position++);
            if (c == '"') return out.toString();
            if (c != '\\') { out.append(c); continue; }
            char escape = text.charAt(position++);
            switch (escape) {
                case 'n': out.append('\n'); break;
                case 't': out.append('\t'); break;
                case 'r': out.append('\r'); break;
                case 'b': out.append('\b'); break;
                case 'f': out.append('\f'); break;
                case 'u':
                    out.append((char) Integer.parseInt(text.substring(position, position + 4), 16));
                    position += 4;
                    break;
                default: out.append(escape);
            }
        }
    }

    private Number numberValue() {
        int start = position;
        while (position < text.length() && "+-0123456789.eE".indexOf(text.charAt(position)) >= 0) position++;
        String raw = text.substring(start, position);
        if (raw.isEmpty()) throw failure("unexpected character");
        if (raw.contains(".") || raw.contains("e") || raw.contains("E")) return Double.parseDouble(raw);
        return Long.parseLong(raw);
    }

    private char peek() {
        if (position >= text.length()) throw failure("unexpected end");
        return text.charAt(position);
    }

    private void expect(char expected) {
        if (peek() != expected) throw failure("expected '" + expected + "'");
        position++;
    }

    private void whitespace() {
        while (position < text.length() && Character.isWhitespace(text.charAt(position))) position++;
    }

    private IllegalArgumentException failure(String message) {
        return new IllegalArgumentException("invalid JSON (" + message + " at " + position + "): " + text);
    }
}
