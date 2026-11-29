package nasa.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableUtils;

/**
 * Composite grouping key: a fixed list of strings, e.g. (log_date, status_code)
 * or (batch_id, resource_path, host).  Resource paths may contain any
 * character (including tabs), so the parts are serialized length-prefixed
 * instead of being joined with a delimiter.  hashCode() only uses
 * String.hashCode(), which is the same in every JVM, so the partitioner sends
 * equal keys to the same reducer.
 */
public class TextTuple implements WritableComparable<TextTuple> {
    private String[] parts = new String[0];

    public TextTuple() {
    }

    public TextTuple(String... parts) {
        this.parts = parts;
    }

    public String get(int i) {
        return parts[i];
    }

    public int size() {
        return parts.length;
    }

    /** A new key without the last part, e.g. (path, host) -> (path). */
    public TextTuple dropLast() {
        return new TextTuple(Arrays.copyOf(parts, parts.length - 1));
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVInt(out, parts.length);
        for (String p : parts) {
            Text.writeString(out, p);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        int n = WritableUtils.readVInt(in);
        parts = new String[n];
        for (int i = 0; i < n; i++) {
            parts[i] = Text.readString(in);
        }
    }

    @Override
    public int compareTo(TextTuple o) {
        int n = Math.min(parts.length, o.parts.length);
        for (int i = 0; i < n; i++) {
            int c = parts[i].compareTo(o.parts[i]);
            if (c != 0) {
                return c;
            }
        }
        return Integer.compare(parts.length, o.parts.length);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof TextTuple && Arrays.equals(parts, ((TextTuple) o).parts);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(parts);
    }

    @Override
    public String toString() {
        return Arrays.toString(parts);
    }
}
