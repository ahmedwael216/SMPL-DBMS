package DB;

import java.io.Serializable;

public class Point3D<T> implements Serializable {
    private static final long serialVersionUID = 1L;
    private final Comparable<?> xDim;
    private final Comparable<?> yDim;
    private final Comparable<?> zDim;
    private final DBVector<Integer> references;

    public Point3D(Comparable<?> xDim, Comparable<?> yDim, Comparable<?> zDim) {
        this.xDim = xDim;
        this.yDim = yDim;
        this.zDim = zDim;
        this.references = new DBVector<>();
    }

    public Comparable<?> getXDim() {
        return xDim;
    }

    public Comparable<?> getYDim() {
        return yDim;
    }

    public Comparable<?> getZDim() {
        return zDim;
    }

    public DBVector<Integer> getReferences() {
        return references;
    }

    public void addReference(Integer pageNumber) {
        if (!references.contains(pageNumber)) {
            references.add(pageNumber);
        }
    }

    public void removeReference(Integer pageNumber) {
        references.remove((Object) pageNumber);
    }

    public void shiftReferencesAfterDeletion(int deletedPageIndex) {
        for (int i = references.size() - 1; i >= 0; i--) {
            int ref = references.get(i);
            if (ref == deletedPageIndex) {
                references.remove(i);
            } else if (ref > deletedPageIndex) {
                references.set(i, ref - 1);
            }
        }
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof Point3D)) {
            return false;
        }
        Point3D<?> point = (Point3D<?>) other;
        return cmp(xDim, point.xDim) == 0
                && cmp(yDim, point.yDim) == 0
                && cmp(zDim, point.zDim) == 0;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int cmp(Comparable left, Comparable right) {
        return left.compareTo(right);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * xDim.hashCode() + yDim.hashCode()) + zDim.hashCode();
    }

    @Override
    public String toString() {
        return "(" + xDim + ", " + yDim + ", " + zDim + ")";
    }
}
