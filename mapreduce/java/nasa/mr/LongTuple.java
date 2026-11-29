package nasa.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/** A small vector of counters, e.g. (request_count, total_bytes), summed component-wise. */
public class LongTuple implements Writable {
    public long[] v = new long[0];

    public LongTuple() {
    }

    public static LongTuple of(long... values) {
        LongTuple t = new LongTuple();
        t.v = values;
        return t;
    }

    public LongTuple copy() {
        return of(v.clone());
    }

    /** Adds o to this tuple (component-wise) and returns this. */
    public LongTuple add(LongTuple o) {
        if (o.v.length != v.length) {
            throw new IllegalStateException("LongTuple length mismatch: " + v.length + " vs " + o.v.length);
        }
        for (int i = 0; i < v.length; i++) {
            v[i] += o.v[i];
        }
        return this;
    }

    /** Sum of all values (Hadoop reuses the value objects while iterating, so copy first). */
    public static LongTuple sum(Iterable<LongTuple> values) {
        LongTuple acc = null;
        for (LongTuple t : values) {
            acc = (acc == null) ? t.copy() : acc.add(t);
        }
        return acc;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVInt(out, v.length);
        for (long x : v) {
            WritableUtils.writeVLong(out, x);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        int n = WritableUtils.readVInt(in);
        v = new long[n];
        for (int i = 0; i < n; i++) {
            v[i] = WritableUtils.readVLong(in);
        }
    }
}
