package nasa.mr;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;

/**
 * Structured representation of one input record, written by the parse job
 * (transform step) as a SequenceFile value and read by every query job.
 * Same fields as the other pipelines (docs/SPEC.md section 3).  Malformed
 * records are kept: is malformed = true, only batchId and rawLine are set.
 */
public class LogRecord implements Writable {
    public int batchId;
    public boolean malformed;
    public String host;
    public String timestamp;        // 'YYYY-MM-DD HH:MM:SS', wall clock as written
    public String tzOffset;
    public String logDate;          // 'YYYY-MM-DD'
    public int logHour;
    public String httpMethod;       // null when absent
    public String resourcePath;     // null when absent
    public String protocolVersion;  // null when absent
    public int statusCode;
    public long bytes;              // '-' -> 0
    public String rawLine;          // only for malformed records

    public void clear() {
        batchId = 0;
        malformed = false;
        host = timestamp = tzOffset = logDate = httpMethod = resourcePath = protocolVersion = rawLine = null;
        logHour = statusCode = 0;
        bytes = 0L;
    }

    private static void writeNullable(DataOutput out, String s) throws IOException {
        out.writeBoolean(s != null);
        if (s != null) {
            Text.writeString(out, s);
        }
    }

    private static String readNullable(DataInput in) throws IOException {
        return in.readBoolean() ? Text.readString(in) : null;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(batchId);
        out.writeBoolean(malformed);
        writeNullable(out, host);
        writeNullable(out, timestamp);
        writeNullable(out, tzOffset);
        writeNullable(out, logDate);
        out.writeInt(logHour);
        writeNullable(out, httpMethod);
        writeNullable(out, resourcePath);
        writeNullable(out, protocolVersion);
        out.writeInt(statusCode);
        out.writeLong(bytes);
        writeNullable(out, rawLine);
    }

    /** JSON form, e.g. for `hadoop fs -text parsed/batch_00001/part-m-00000`. */
    @Override
    public String toString() {
        Json j = new Json().num("batch_id", batchId).bool("is_malformed", malformed);
        if (malformed) {
            return j.str("raw_line", rawLine).end();
        }
        return j.str("host", host).str("timestamp", timestamp).str("tz_offset", tzOffset)
                .str("log_date", logDate).num("log_hour", logHour).str("http_method", httpMethod)
                .str("resource_path", resourcePath).str("protocol_version", protocolVersion)
                .num("status_code", statusCode).num("bytes_transferred", bytes).end();
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        batchId = in.readInt();
        malformed = in.readBoolean();
        host = readNullable(in);
        timestamp = readNullable(in);
        tzOffset = readNullable(in);
        logDate = readNullable(in);
        logHour = in.readInt();
        httpMethod = readNullable(in);
        resourcePath = readNullable(in);
        protocolVersion = readNullable(in);
        statusCode = in.readInt();
        bytes = in.readLong();
        rawLine = readNullable(in);
    }
}
