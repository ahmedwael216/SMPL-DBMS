package DB;

import java.io.Serializable;
import java.util.HashSet;

public class Node<T> implements Serializable {
    private static final long serialVersionUID = 2L;
    private Node<T>[] children;
    private final DimRange xRange;
    private final DimRange yRange;
    private final DimRange zRange;
    private final int maxCapacity;
    DBVector<Point3D<T>> points;

    public Node(Comparable<?> minX, Comparable<?> minY, Comparable<?> minZ,
                Comparable<?> maxX, Comparable<?> maxY, Comparable<?> maxZ) {
        this.xRange = new DimRange(minX, maxX);
        this.yRange = new DimRange(minY, maxY);
        this.zRange = new DimRange(minZ, maxZ);
        this.maxCapacity = DBApp.maxEntriesCountNode;
        this.points = new DBVector<>();
    }

    public Node<T>[] getChildren() {
        return this.children;
    }

    public DimRange getXRange() {
        return this.xRange;
    }

    public DimRange getYRange() {
        return this.yRange;
    }

    public DimRange getZRange() {
        return this.zRange;
    }

    public boolean isLeaf() {
        return children == null;
    }

    public void insert(Point3D<T> point, int pageNumber) throws DBAppException {
        if (!inRange(point)) {
            throw new DBAppException("The inserted point is out of valid range, the point: " + point);
        }
        if (children == null) {
            int index = points.indexOf(point);
            if (index != -1) {
                points.get(index).addReference(pageNumber);
                return;
            }
            point.addReference(pageNumber);
            points.add(point);
            if (points.size() > maxCapacity) {
                split();
            }
            return;
        }
        for (Node<T> child : children) {
            if (child.inRange(point)) {
                child.insert(point, pageNumber);
                return;
            }
        }
        throw new DBAppException("The inserted point is out of valid range, the point: " + point);
    }

    private void split() {
        DimRange[] newRangeX = xRange.split();
        DimRange[] newRangeY = yRange.split();
        DimRange[] newRangeZ = zRange.split();

        @SuppressWarnings("unchecked")
        Node<T>[] newChildren = new Node[8];
        children = newChildren;
        for (int i = 0; i < 8; i++) {
            int bx = (i >> 2) & 1;
            int by = (i >> 1) & 1;
            int bz = i & 1;
            children[i] = new Node<>(
                    newRangeX[bx].getMin(), newRangeY[by].getMin(), newRangeZ[bz].getMin(),
                    newRangeX[bx].getMax(), newRangeY[by].getMax(), newRangeZ[bz].getMax());
        }
        for (Point3D<T> point : this.points) {
            for (Node<T> child : children) {
                if (child.inRange(point)) {
                    child.points.add(point);
                    break;
                }
            }
        }
        this.points.clear();
    }

    public DBVector<Integer> search(DimRange x, DimRange y, DimRange z,
                                    boolean includeXL, boolean includeYL, boolean includeZL,
                                    boolean includeXR, boolean includeYR, boolean includeZR) {
        HashSet<Integer> unique = new HashSet<>(
                searchHelper(x, y, z, includeXL, includeYL, includeZL, includeXR, includeYR, includeZR));
        DBVector<Integer> result = new DBVector<>();
        result.addAll(unique);
        return result;
    }

    private DBVector<Integer> searchHelper(DimRange x, DimRange y, DimRange z,
                                           boolean includeXL, boolean includeYL, boolean includeZL,
                                           boolean includeXR, boolean includeYR, boolean includeZR) {
        DBVector<Integer> result = new DBVector<>();
        if (children == null) {
            for (Point3D<T> point : points) {
                if (x.inRange(asComparable(point.getXDim()))
                        && y.inRange(asComparable(point.getYDim()))
                        && z.inRange(asComparable(point.getZDim()))) {
                    result.addAll(point.getReferences());
                }
            }
            return result;
        }
        for (Node<T> child : children) {
            if (child.xRange.intersect(x, includeXL, includeXR)
                    && child.yRange.intersect(y, includeYL, includeYR)
                    && child.zRange.intersect(z, includeZL, includeZR)) {
                result.addAll(child.searchHelper(x, y, z, includeXL, includeYL, includeZL,
                        includeXR, includeYR, includeZR));
            }
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private Comparable<Object> asComparable(Comparable<?> value) {
        return (Comparable<Object>) value;
    }

    public void delete(Point3D<T> point, boolean deleteSingle, int pageNumber) throws DBAppException {
        if (!inRange(point)) {
            throw new DBAppException("The point is out of valid range, the point: " + point);
        }
        if (!deleteRecursive(point, deleteSingle, pageNumber)) {
            throw new DBAppException("The point to be deleted is not found");
        }
    }

    private boolean deleteRecursive(Point3D<T> point, boolean deleteSingle, int pageNumber) {
        if (children == null) {
            int index = points.indexOf(point);
            if (index < 0) {
                return false;
            }
            Point3D<T> stored = points.get(index);
            if (deleteSingle) {
                stored.removeReference(pageNumber);
                if (stored.getReferences().isEmpty()) {
                    points.remove(index);
                }
            } else {
                points.remove(index);
            }
            return true;
        }
        for (Node<T> child : children) {
            if (child.inRange(point)) {
                boolean removed = child.deleteRecursive(point, deleteSingle, pageNumber);
                if (removed && allChildrenEmpty()) {
                    children = null;
                }
                return removed;
            }
        }
        return false;
    }

    private boolean allChildrenEmpty() {
        if (children == null) {
            return true;
        }
        for (Node<T> child : children) {
            if (child.children != null || !child.points.isEmpty()) {
                return false;
            }
        }
        return true;
    }

    private Node<T> getLeaf(Point3D<T> point) {
        if (children == null) {
            return inRange(point) ? this : null;
        }
        if (!inRange(point)) {
            return null;
        }
        for (Node<T> child : children) {
            if (child.inRange(point)) {
                return child.getLeaf(point);
            }
        }
        return null;
    }

    public DBVector<Integer> searchPoint(Point3D<?> point) {
        DBVector<Integer> result = new DBVector<>();
        if (children == null) {
            for (Point3D<T> stored : points) {
                if (stored.equals(point)) {
                    result.addAll(stored.getReferences());
                }
            }
            return result;
        }
        for (Node<T> child : children) {
            if (child.inRange((Point3D) point)) {
                result.addAll(child.searchPoint(point));
            }
        }
        return result;
    }

    public void update(Point3D<T> point, int pageNumber) throws DBAppException {
        if (!inRange(point)) {
            throw new DBAppException("The point is out of valid range, the point: " + point);
        }
        Node<T> leaf = getLeaf(point);
        if (leaf == null) {
            throw new DBAppException("The point is out of valid range, the point: " + point);
        }
        int index = leaf.points.indexOf(point);
        if (index >= 0) {
            leaf.points.get(index).addReference(pageNumber);
            return;
        }
        point.addReference(pageNumber);
        leaf.points.add(point);
        if (leaf.points.size() > maxCapacity) {
            leaf.split();
        }
    }

    public void shiftReferencesAfterDeletion(int deletedPageIndex) {
        for (Point3D<T> point : points) {
            point.shiftReferencesAfterDeletion(deletedPageIndex);
        }
        if (children != null) {
            for (Node<T> child : children) {
                child.shiftReferencesAfterDeletion(deletedPageIndex);
            }
        }
    }

    private boolean inRange(Point3D<?> point) {
        return xRange.inRange(asComparable(point.getXDim()))
                && yRange.inRange(asComparable(point.getYDim()))
                && zRange.inRange(asComparable(point.getZDim()));
    }

    public void printComplete() {
        System.out.println(this);
        if (children == null) {
            return;
        }
        for (Node<T> child : children) {
            child.printComplete();
        }
    }

    @Override
    public String toString() {
        return "Node{" +
                "xRange=" + xRange +
                ", yRange=" + yRange +
                ", zRange=" + zRange +
                ", points=" + points +
                '}';
    }
}
