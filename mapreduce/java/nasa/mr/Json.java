package nasa.mr;

/** Minimal JSON object writer for the query result lines (one object per line). */
final class Json {
    private final StringBuilder sb = new StringBuilder("{");
    private boolean first = true;

    private void key(String k) {
        if (!first) {
            sb.append(',');
        }
        first = false;
        quote(k);
        sb.append(':');
    }

    Json str(String k, String v) {
        key(k);
        if (v == null) {
            sb.append("null");
        } else {
            quote(v);
        }
        return this;
    }

    Json num(String k, long v) {
        key(k);
        sb.append(v);
        return this;
    }

    Json bool(String k, boolean v) {
        key(k);
        sb.append(v);
        return this;
    }

    /** Double.toString is the shortest exact representation ("1.0E-4" is valid JSON). */
    Json dbl(String k, double v) {
        if (Double.isNaN(v) || Double.isInfinite(v)) {
            throw new IllegalArgumentException("not a finite number: " + k + "=" + v);
        }
        key(k);
        sb.append(Double.toString(v));
        return this;
    }

    private void quote(String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
    }

    String end() {
        return sb.append('}').toString();
    }
}
