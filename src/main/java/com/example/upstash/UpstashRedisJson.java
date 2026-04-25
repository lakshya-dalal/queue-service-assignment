package com.example.upstash;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Small JSON utility tailored to the Upstash REST payloads used in this assignment. */
public final class UpstashRedisJson {
  private final String text;
  private int pos;

  private UpstashRedisJson(String text) {
    this.text = text;
  }

  public static String writeArray(List<?> values) {
    StringBuilder out = new StringBuilder();
    out.append('[');
    for (int i = 0; i < values.size(); i++) {
      if (i > 0) out.append(',');
      writeValue(out, values.get(i));
    }
    out.append(']');
    return out.toString();
  }

  public static Object parseUpstashResult(String json) {
    UpstashRedisJson parser = new UpstashRedisJson(json);
    Object parsed = parser.parseValue();
    if (!(parsed instanceof ParsedObject)) {
      throw new IllegalStateException("Invalid Upstash JSON response: " + json);
    }
    ParsedObject object = (ParsedObject) parsed;
    if (object.hasError) throw new IllegalStateException("Upstash Redis error: " + object.error);
    return object.result;
  }

  private static void writeValue(StringBuilder out, Object value) {
    if (value == null) {
      out.append("null");
    } else if (value instanceof Number || value instanceof Boolean) {
      out.append(value);
    } else {
      writeString(out, String.valueOf(value));
    }
  }

  private static void writeString(StringBuilder out, String value) {
    out.append('"');
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      switch (c) {
        case '"':
          out.append("\\\"");
          break;
        case '\\':
          out.append("\\\\");
          break;
        case '\b':
          out.append("\\b");
          break;
        case '\f':
          out.append("\\f");
          break;
        case '\n':
          out.append("\\n");
          break;
        case '\r':
          out.append("\\r");
          break;
        case '\t':
          out.append("\\t");
          break;
        default:
          if (c < 0x20) {
            out.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
          } else {
            out.append(c);
          }
      }
    }
    out.append('"');
  }

  private Object parseValue() {
    skipWhitespace();
    if (pos >= text.length()) throw invalid();
    char c = text.charAt(pos);
    if (c == '"') return parseString();
    if (c == '{') return parseObject();
    if (c == '[') return parseArray();
    if (c == 'n' && text.startsWith("null", pos)) {
      pos += 4;
      return null;
    }
    if (c == '-' || Character.isDigit(c)) return parseNumber();
    throw invalid();
  }

  private ParsedObject parseObject() {
    ParsedObject object = new ParsedObject();
    expect('{');
    skipWhitespace();
    if (peek('}')) return object;
    while (true) {
      String key = parseString();
      skipWhitespace();
      expect(':');
      Object value = parseValue();
      if ("result".equals(key)) object.result = value;
      if ("error".equals(key)) {
        object.hasError = true;
        object.error = String.valueOf(value);
      }
      skipWhitespace();
      if (peek('}')) return object;
      expect(',');
    }
  }

  private List<Object> parseArray() {
    List<Object> values = new ArrayList<>();
    expect('[');
    skipWhitespace();
    if (peek(']')) return values;
    while (true) {
      values.add(parseValue());
      skipWhitespace();
      if (peek(']')) return values;
      expect(',');
    }
  }

  private String parseString() {
    expect('"');
    StringBuilder out = new StringBuilder();
    while (pos < text.length()) {
      char c = text.charAt(pos++);
      if (c == '"') return out.toString();
      if (c != '\\') {
        out.append(c);
        continue;
      }
      if (pos >= text.length()) throw invalid();
      char escaped = text.charAt(pos++);
      switch (escaped) {
        case '"':
        case '\\':
        case '/':
          out.append(escaped);
          break;
        case 'b':
          out.append('\b');
          break;
        case 'f':
          out.append('\f');
          break;
        case 'n':
          out.append('\n');
          break;
        case 'r':
          out.append('\r');
          break;
        case 't':
          out.append('\t');
          break;
        case 'u':
          if (pos + 4 > text.length()) throw invalid();
          out.append((char) Integer.parseInt(text.substring(pos, pos + 4), 16));
          pos += 4;
          break;
        default:
          throw invalid();
      }
    }
    throw invalid();
  }

  private Number parseNumber() {
    int start = pos;
    if (text.charAt(pos) == '-') pos++;
    while (pos < text.length() && Character.isDigit(text.charAt(pos))) pos++;
    if (pos < text.length() && text.charAt(pos) == '.') {
      pos++;
      while (pos < text.length() && Character.isDigit(text.charAt(pos))) pos++;
      return Double.parseDouble(text.substring(start, pos));
    }
    return Long.parseLong(text.substring(start, pos));
  }

  private boolean peek(char expected) {
    skipWhitespace();
    if (pos < text.length() && text.charAt(pos) == expected) {
      pos++;
      return true;
    }
    return false;
  }

  private void expect(char expected) {
    skipWhitespace();
    if (pos >= text.length() || text.charAt(pos++) != expected) throw invalid();
  }

  private void skipWhitespace() {
    while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) pos++;
  }

  private IllegalStateException invalid() {
    return new IllegalStateException("Invalid JSON near position " + pos + ": " + text);
  }

  private static final class ParsedObject {
    Object result;
    boolean hasError;
    String error;
  }
}
