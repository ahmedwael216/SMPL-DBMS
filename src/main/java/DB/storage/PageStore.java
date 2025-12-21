package DB.storage;

import DB.DBAppException;
import DB.DBVector;
import DB.DimRange;
import DB.Node;
import DB.Page;
import DB.Record;
import DB.Table;
import DB.config.ConfigStore;
import DB.index.IndexManager;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Page-level storage operations: locating, reading, writing, inserting,
 * deleting and updating pages while keeping indexes and config in sync.
 */
public class PageStore {
    private final TableLayout layout;
    private final ConfigStore config;

    public PageStore(TableLayout layout) {
        this.layout = layout;
        this.config = new ConfigStore(layout.configFile());
    }

    public ConfigStore getConfig() {
        return config;
    }

    public int pageCount(String tableName) throws IOException {
        return config.getTablePages(tableName);
    }

    public void setPageCount(String tableName, int pages) throws IOException {
        config.setTablePages(tableName, pages);
    }

    public void serialize(String tableName, Page page, int pageIndex) throws IOException {
        Serializer.serialize(page, layout.pageFile(tableName, pageIndex));
    }

    public Page deserialize(String tableName, int pageIndex) throws IOException, ClassNotFoundException {
        return Serializer.deserialize(layout.pageFile(tableName, pageIndex), Page.class);
    }

    public int findPageNumber(String tableName, Comparable<?> primaryKey)
            throws IOException, ClassNotFoundException {
        int n = pageCount(tableName);
        if (n == 0) {
            return 0;
        }
        int low = 0;
        int high = n - 1;
        int answer = n - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            Page page = deserialize(tableName, mid);
            if (asComparable(primaryKey).compareTo(page.getMaxValue()) <= 0) {
                answer = mid;
                high = mid - 1;
            } else {
                low = mid + 1;
            }
        }
        return answer;
    }

    public void insert(Table table, Record record) throws DBAppException, IOException, ClassNotFoundException {
        String tableName = table.getName();
        int pages = pageCount(tableName);
        if (pages == 0) {
            Page page = new Page();
            page.insertRecord(record);
            serialize(tableName, page, 0);
            setPageCount(tableName, 1);
            IndexManager.insert(table, record, 0);
            return;
        }

        Comparable<?> pk = (Comparable<?>) record.getPrimaryKey();
        int pageIndex = findPageNumber(tableName, pk);
        IndexManager.insert(table, record, pageIndex);
        Page page = deserialize(tableName, pageIndex);
        Record overflow = page.insertRecord(record);
        serialize(tableName, page, pageIndex);

        while (overflow != null) {
            IndexManager.remove(table, overflow, pageIndex);
            pageIndex++;
            if (pageIndex < pageCount(tableName)) {
                Page nextPage = deserialize(tableName, pageIndex);
                IndexManager.insert(table, overflow, pageIndex);
                overflow = nextPage.insertRecord(overflow);
                serialize(tableName, nextPage, pageIndex);
            } else {
                setPageCount(tableName, pageIndex + 1);
                Page newPage = new Page();
                IndexManager.insert(table, overflow, pageIndex);
                overflow = newPage.insertRecord(overflow);
                serialize(tableName, newPage, pageIndex);
            }
        }
    }

    public int delete(Table table, Record record)
            throws DBAppException, IOException, ClassNotFoundException {
        String tableName = table.getName();
        int pages = pageCount(tableName);
        if (pages == 0) {
            throw new DBAppException("Table is empty");
        }

        Comparable<?> pk = (Comparable<?>) record.getPrimaryKey();
        if (pk != null) {
            return deleteByPrimaryKey(table, record, pk, pages);
        }
        return deleteMatching(table, record, pages);
    }

    private int deleteByPrimaryKey(Table table, Record record, Comparable<?> pk, int pages)
            throws DBAppException, IOException, ClassNotFoundException {
        String tableName = table.getName();
        int pageIndex = findPageNumber(tableName, pk);
        Page page = deserialize(tableName, pageIndex);
        Record removed = page.deleteByPrimaryKey((java.io.Serializable) pk);
        if (removed == null) {
            throw new DBAppException("Record not found!");
        }
        IndexManager.remove(table, removed, pageIndex);
        if (page.isEmpty()) {
            deletePage(table, pageIndex, pages);
        } else {
            serialize(tableName, page, pageIndex);
        }
        return 1;
    }

    private int deleteMatching(Table table, Record record, int pages)
            throws DBAppException, IOException, ClassNotFoundException {
        String tableName = table.getName();
        List<Integer> candidates = new ArrayList<>(candidatePagesForDelete(table, record, pages));
        candidates.sort(Comparator.reverseOrder());

        int totalDeleted = 0;
        for (int pageIndex : candidates) {
            if (pageIndex < 0 || pageIndex >= pageCount(tableName)) {
                continue;
            }
            Page page = deserialize(tableName, pageIndex);
            DBVector<Record> removed = page.deleteMatching(record);
            if (removed.isEmpty()) {
                continue;
            }
            for (Record removedRecord : removed) {
                IndexManager.remove(table, removedRecord, pageIndex);
            }
            totalDeleted += removed.size();
            if (page.isEmpty()) {
                deletePage(table, pageIndex, pageCount(tableName));
            } else {
                serialize(tableName, page, pageIndex);
            }
        }

        if (totalDeleted == 0) {
            throw new DBAppException("No matching records found!");
        }
        return totalDeleted;
    }

    private Set<Integer> candidatePagesForDelete(Table table, Record query, int pages)
            throws DBAppException, IOException, ClassNotFoundException {
        String[] keys = table.getKeys();
        for (Map.Entry<String, Node> entry : table.getTableIndices().entrySet()) {
            String[] indexColumns = entry.getKey().split(",");
            int[] indices = new int[3];
            boolean usable = true;
            for (int i = 0; i < 3; i++) {
                indices[i] = IndexManager.columnIndex(keys, indexColumns[i]);
                if (indices[i] < 0 || query.getItem(indices[i]) == null) {
                    usable = false;
                    break;
                }
            }
            if (!usable) {
                continue;
            }
            DimRange x = new DimRange((Comparable<?>) query.getItem(indices[0]), (Comparable<?>) query.getItem(indices[0]));
            DimRange y = new DimRange((Comparable<?>) query.getItem(indices[1]), (Comparable<?>) query.getItem(indices[1]));
            DimRange z = new DimRange((Comparable<?>) query.getItem(indices[2]), (Comparable<?>) query.getItem(indices[2]));
            DBVector<Integer> result = entry.getValue().search(x, y, z, true, true, true, true, true, true);
            return new LinkedHashSet<>(result);
        }
        Set<Integer> all = new LinkedHashSet<>();
        for (int i = 0; i < pages; i++) {
            all.add(i);
        }
        return all;
    }

    private void deletePage(Table table, int pageIndex, int totalPages)
            throws IOException, ClassNotFoundException {
        String tableName = table.getName();
        for (int i = pageIndex + 1; i < totalPages; i++) {
            Page page = deserialize(tableName, i);
            serialize(tableName, page, i - 1);
        }
        File lastPage = layout.pageFile(tableName, totalPages - 1);
        Files.deleteIfExists(lastPage.toPath());
        setPageCount(tableName, totalPages - 1);
        IndexManager.shiftPagesAfterDeletion(table, pageIndex);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Comparable<Object> asComparable(Comparable<?> value) {
        return (Comparable) value;
    }

    public Record findByPrimaryKey(String tableName, Comparable<?> pk)
            throws IOException, ClassNotFoundException {
        int pages = pageCount(tableName);
        if (pages == 0) {
            return null;
        }
        int pageIndex = findPageNumber(tableName, pk);
        return deserialize(tableName, pageIndex).findByPrimaryKey((java.io.Serializable) pk);
    }

    public void update(Table table, Record newRecord)
            throws DBAppException, IOException, ClassNotFoundException {
        String tableName = table.getName();
        int pages = pageCount(tableName);
        if (pages == 0) {
            throw new DBAppException("Table is empty");
        }
        Comparable<?> pk = (Comparable<?>) newRecord.getPrimaryKey();
        int pageIndex = findPageNumber(tableName, pk);
        Page page = deserialize(tableName, pageIndex);
        Record oldRecord = page.findByPrimaryKey((java.io.Serializable) pk);
        if (oldRecord == null) {
            throw new DBAppException("Record not found!");
        }
        page.updateRecord(newRecord);
        IndexManager.update(table, oldRecord, newRecord, pageIndex);
        serialize(tableName, page, pageIndex);
    }
}
