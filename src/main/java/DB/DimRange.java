package DB;

import DB.types.TypeRegistry;

import java.io.Serializable;
import java.util.Objects;

public class DimRange implements Serializable {
    private static final long serialVersionUID = 1L;
    private final Comparable<?> min;
    private final Comparable<?> max;

    public DimRange(Comparable<?> min, Comparable<?> max) {
        this.min = min;
        this.max = max;
    }

    public DimRange[] split() {
        Comparable<?> mid = TypeRegistry.midpoint(min, max);
        return new DimRange[]{new DimRange(min, mid), new DimRange(mid, max)};
    }

    public boolean inRange(Comparable<?> value) {
        return cmp(min, value) <= 0 && cmp(max, value) >= 0;
    }

    public boolean intersect(DimRange other, boolean includeLeft, boolean includeRight) {
        boolean leftOk = includeLeft
                ? cmp(max, other.min) >= 0
                : cmp(max, other.min) > 0;
        boolean rightOk = includeRight
                ? cmp(min, other.max) <= 0
                : cmp(min, other.max) < 0;
        return leftOk && rightOk;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int cmp(Comparable left, Comparable right) {
        return left.compareTo(right);
    }

    public Comparable<?> getMin() {
        return min;
    }

    public Comparable<?> getMax() {
        return max;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof DimRange)) {
            return false;
        }
        DimRange range = (DimRange) other;
        return min.equals(range.min) && max.equals(range.max);
    }

    @Override
    public int hashCode() {
        return Objects.hash(min, max);
    }

    @Override
    public String toString() {
        return min + " " + max;
    }
}
