package DB;

import DB.config.ConfigStore;
import DB.metadata.ColumnMetadata;
import DB.metadata.MetadataTable;
import DB.query.QueryExecutor;
import DB.storage.PageStore;
import DB.storage.TableLayout;
import DB.types.TypeRegistry;

import java.io.File;
import java.io.IOException;
import java.text.ParseException;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.Map;

public class Table implements java.io.Serializable {
    private static final long serialVersionUID = 2L;

    private final String name;
    public Record prototype;
    private int size;

    public String[] keys;
    public DBVector<Integer> test;

    private final HashMap<String, Node> tableIndices;

    private transient MetadataTable metadataCache;

    public Table(String strTableName,
                 String strClusteringKeyColumn,
                 Hashtable<String, String> htblColNameType,
                 Hashtable<String, String> htblColNameMin,
                 Hashtable<String, String> htblColNameMax)
            throws DBAppException, IOException {

        if (htblColNameType == null || htblColNameType.isEmpty()) {
            throw new DBAppException("A table must have at least one column");
        }
        if (!htblColNameType.containsKey(strClusteringKeyColumn)) {
            throw new DBAppException("Clustering key column '" + strClusteringKeyColumn + "' does not exist");
        }

        this.name = strTableName;
        this.keys = getKeys(htblColNameType, strClusteringKeyColumn);
        this.tableIndices = new HashMap<>();
        this.test = new DBVector<>();

        for (Map.Entry<String, String> entry : htblColNameType.entrySet()) {
            String column = entry.getKey();
            String type = entry.getValue();
            String min = htblColNameMin.get(column);
            String max = htblColNameMax.get(column);
            if (!TypeRegistry.isValid(type, min) || !TypeRegistry.isValid(type, max)) {
                throw new DBAppException("Invalid Value for column " + column);
            }
        }

        TableLayout layout = layout();
        File tableDir = layout.tableDirectory(name);
        if (!tableDir.exists() && !tableDir.mkdirs()) {
            throw new IOException("Could not create table directory: " + tableDir.getAbsolutePath());
        }

        MetadataTable metadata = buildMetadata(strTableName, strClusteringKeyColumn,
                htblColNameType, htblColNameMin, htblColNameMax);
        metadata.save(layout.metadataFile(name));
        this.metadataCache = metadata;

        this.prototype = new Record(strClusteringKeyColumn, htblColNameType);
        this.size = 0;
    }

    private static MetadataTable buildMetadata(String tableName,
                                               String clusteringKey,
                                               Hashtable<String, String> types,
                                               Hashtable<String, String> mins,
                                               Hashtable<String, String> maxs) {
        Map<String, String> normalizedTypes = new java.util.LinkedHashMap<>();
        for (Map.Entry<String, String> entry : types.entrySet()) {
            normalizedTypes.put(entry.getKey(), TypeRegistry.normalize(entry.getValue()));
        }
        return MetadataTable.fromSchema(tableName, clusteringKey, normalizedTypes, mins, maxs);
    }

    private static TableLayout layout() {
        File dbDir = DBApp.currentDBFile;
        if (dbDir == null) {
            dbDir = new File(DBApp.rootPath, DBApp.selectedDBName == null ? "src/main/resources" : DBApp.selectedDBName);
        }
        return new TableLayout(dbDir);
    }

    private PageStore pageStore() {
        return new PageStore(layout());
    }

    private MetadataTable metadata() throws IOException {
        if (metadataCache == null) {
            metadataCache = MetadataTable.load(layout().metadataFile(name));
        }
        return metadataCache;
    }

    public int getSize() {
        return this.size;
    }

    public String getName() {
        return name;
    }

    public String[] getKeys() {
        return keys;
    }

    public Record getPrototype() {
        return prototype;
    }

    public HashMap<String, Node> getTableIndices() {
        return this.tableIndices;
    }

    public void addIndex(String indexCols, Node root) {
        test.add(1);
        this.tableIndices.put(indexCols, root);
    }

    public String[] getMaxAndMinString(String columnName) throws IOException {
        return metadata().getMinMax(columnName);
    }

    public static Comparable[] getMinMaxType(String[] colMinMax, String className) throws ParseException {
        return TypeRegistry.parseMinMax(className, colMinMax[0], colMinMax[1]);
    }

    private String[] getKeys(Hashtable<String, String> keysTypes, String clusteringKey) {
        String[] result = new String[keysTypes.size()];
        result[0] = clusteringKey;
        int i = 1;
        for (String key : keysTypes.keySet()) {
            if (!key.equals(clusteringKey)) {
                result[i++] = key;
            }
        }
        return result;
    }

    public String getKeyType(String key) throws IOException {
        return metadata().getColumnType(key);
    }

    public static Comparable[] getMinMaxComparable(String columnName, Table table)
            throws IOException, DBAppException {
        String[] minAndMax = table.getMaxAndMinString(columnName);
        if (minAndMax == null) {
            throw new DBAppException("Column '" + columnName + "' does not exist");
        }
        String className = table.getKeyType(columnName);
        try {
            return TypeRegistry.parseMinMax(className, minAndMax[0], minAndMax[1]);
        } catch (RuntimeException e) {
            throw new DBAppException("Invalid Value for column " + columnName);
        }
    }

    private boolean checkValidity(String columnName, Comparable<?> value)
            throws IOException, DBAppException {
        if (value == null) {
            return true;
        }
        String type = getKeyType(columnName);
        String[] minMax = getMaxAndMinString(columnName);
        if (type == null || minMax == null) {
            throw new DBAppException("Column '" + columnName + "' does not exist");
        }
        return TypeRegistry.withinRange(type, minMax[0], minMax[1], value);
    }

    private boolean checkRecord(Record record) throws DBAppException, IOException {
        for (int i = 0; i < record.getDBVector().size(); i++) {
            Object value = record.getItem(i);
            if (value != null && !checkValidity(keys[i], (Comparable<?>) value)) {
                return false;
            }
        }
        return true;
    }

    private Record getRecord(Hashtable<String, Object> htblColNameValue)
            throws DBAppException, CloneNotSupportedException {
        Record record = (Record) prototype.clone();
        for (int keyIndex = 0; keyIndex < keys.length; keyIndex++) {
            if (!htblColNameValue.containsKey(keys[keyIndex])) {
                record.setItem(keyIndex, null);
            } else {
                Object value = htblColNameValue.get(keys[keyIndex]);
                if (value != null && !(value instanceof java.io.Serializable)) {
                    throw new DBAppException("Value for column " + keys[keyIndex] + " is not serializable");
                }
                record.setItem(keyIndex, (java.io.Serializable) value);
            }
        }
        return record;
    }

    public void insertIntoTable(String strTableName, Hashtable<String, Object> htblColNameValue)
            throws DBAppException, IOException, ClassNotFoundException, CloneNotSupportedException, ParseException {
        String clusteringKey = keys[0];
        if (!htblColNameValue.containsKey(clusteringKey)) {
            throw new DBAppException("the clustering key must be inserterd");
        }
        Record record = getRecord(htblColNameValue);
        if (!checkRecord(record)) {
            throw new DBAppException("Please enter valid data");
        }
        pageStore().insert(this, record);
        size++;
    }

    public void deleteFromTable(String strTableName, Hashtable<String, Object> htblColNameValue)
            throws DBAppException, IOException, ClassNotFoundException, ParseException, CloneNotSupportedException {
        Record record = getRecord(htblColNameValue);
        size -= pageStore().delete(this, record);
    }

    public static void setNumberOfPagesForTable(String name, int pages) {
        try {
            new ConfigStore(configFile()).setTablePages(name, pages);
        } catch (IOException e) {
            throw new IllegalStateException("Could not update config for table " + name, e);
        }
    }

    private static File configFile() {
        if (DBApp.currentConfigFile != null) {
            return DBApp.currentConfigFile;
        }
        return layout().configFile();
    }

    private Comparable<?> typedValue(String value, String type) throws DBAppException {
        if (!TypeRegistry.isValid(type, value)) {
            throw new DBAppException("Invalid value for type " + type + " : " + value);
        }
        return TypeRegistry.parse(type, value);
    }

    public void updateTable(String strTableName, String clusteringKeyValue, Hashtable<String, Object> htblColNameValue)
            throws DBAppException, IOException, CloneNotSupportedException, ClassNotFoundException {
        String primaryKeyType = getKeyType(keys[0]);
        Comparable<?> pk = typedValue(clusteringKeyValue, primaryKeyType);

        PageStore store = pageStore();
        Record existing = store.findByPrimaryKey(name, pk);
        if (existing == null) {
            throw new DBAppException("Record not found!");
        }

        Record updated = (Record) prototype.clone();
        for (int i = 0; i < keys.length; i++) {
            updated.setItem(i, existing.getItem(i));
        }
        for (int i = 1; i < keys.length; i++) {
            if (htblColNameValue.containsKey(keys[i])) {
                Object value = htblColNameValue.get(keys[i]);
                if (value != null && !(value instanceof java.io.Serializable)) {
                    throw new DBAppException("Value for column " + keys[i] + " is not serializable");
                }
                updated.setItem(i, (java.io.Serializable) value);
            }
        }
        if (!checkRecord(updated)) {
            throw new DBAppException("Please enter valid data");
        }
        store.update(this, updated);
    }

    public static int getNumberOfPagesForTable(String name) {
        try {
            return new ConfigStore(configFile()).getTablePages(name);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read config for table " + name, e);
        }
    }

    @Override
    public String toString() {
        try {
            return TablePersistence.printTable(this.name) + "\n size = " + size;
        } catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException(e);
        }
    }

    public int[] getAllMaxValuesString() throws IOException {
        java.util.List<ColumnMetadata> columns = metadata().getColumns();
        int[] max = new int[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            max[i] = columns.get(i).getMax().length();
        }
        return max;
    }

    public static Node createRootNode(Table table, String[] strarrColName)
            throws IOException, ParseException, DBAppException {
        Comparable[] minMaxX = getMinMaxComparable(strarrColName[0], table);
        Comparable[] minMaxY = getMinMaxComparable(strarrColName[1], table);
        Comparable[] minMaxZ = getMinMaxComparable(strarrColName[2], table);
        return new Node(minMaxX[0], minMaxY[0], minMaxZ[0], minMaxX[1], minMaxY[1], minMaxZ[1]);
    }

    public static Point3D createPoint(Table table, Record record, String[] strarrColName) {
        int xIndex = -1;
        int yIndex = -1;
        int zIndex = -1;
        for (int i = 0; i < table.keys.length; i++) {
            if (table.keys[i].equals(strarrColName[0])) {
                xIndex = i;
            }
            if (table.keys[i].equals(strarrColName[1])) {
                yIndex = i;
            }
            if (table.keys[i].equals(strarrColName[2])) {
                zIndex = i;
            }
        }
        Comparable<?> x = (Comparable<?>) record.getItem(xIndex);
        Comparable<?> y = (Comparable<?>) record.getItem(yIndex);
        Comparable<?> z = (Comparable<?>) record.getItem(zIndex);
        return new Point3D<>(x, y, z);
    }

    public Node insertLinearIntoIndex(String strTableName, String[] strarrColName)
            throws IOException, ClassNotFoundException, DBAppException, ParseException {
        for (Map.Entry<String, Node> entry : this.tableIndices.entrySet()) {
            String[] indexCols = entry.getKey().split(",");
            for (String existing : indexCols) {
                for (String requested : strarrColName) {
                    if (existing.equals(requested)) {
                        throw new DBAppException("One column or more already have an index!");
                    }
                }
            }
        }
        return createRootNode(this, strarrColName);
    }

    public void createIndex(String strTableName, String[] strarrColName)
            throws DBAppException, IOException, ClassNotFoundException, ParseException {
        if (strarrColName.length != 3) {
            throw new DBAppException("There must be three columns in order to create the index.");
        }
        for (String column : strarrColName) {
            if (getKeyType(column) == null) {
                throw new DBAppException("Column '" + column + "' does not exist");
            }
        }
        Node root = insertLinearIntoIndex(strTableName, strarrColName);
        PageStore store = pageStore();
        int pageCount = store.pageCount(name);
        for (int pageIndex = 0; pageIndex < pageCount; pageIndex++) {
            Page page = store.deserialize(name, pageIndex);
            for (Record record : page.getRecords()) {
                Point3D<?> point = createPoint(this, record, strarrColName);
                root.insert(point, pageIndex);
            }
        }
        String indexKey = String.join(",", strarrColName);
        tableIndices.put(indexKey, root);
        test.add(1);
    }

    public DBVector<Record> selectFromTable(String strTableName, SQLTerm[] arrSQLTerms, String[] strarrOperators)
            throws DBAppException, IOException, ParseException, ClassNotFoundException {
        return new QueryExecutor(this, layout()).execute(arrSQLTerms, strarrOperators);
    }

    public static DBVector<Record> and(DBVector<Record> firstSet, DBVector<Record> secondSet) {
        java.util.HashSet<Record> firstLookup = new java.util.HashSet<>(firstSet);
        DBVector<Record> result = new DBVector<>();
        for (Record record : secondSet) {
            if (firstLookup.contains(record) && !result.contains(record)) {
                result.add(record);
            }
        }
        return result;
    }

    public static DBVector<Record> or(DBVector<Record> firstSet, DBVector<Record> secondSet) {
        java.util.LinkedHashSet<Record> unique = new java.util.LinkedHashSet<>(firstSet);
        unique.addAll(secondSet);
        return new DBVector<>(unique);
    }

    public static DBVector<Record> xor(DBVector<Record> firstSet, DBVector<Record> secondSet) {
        java.util.LinkedHashSet<Record> result = new java.util.LinkedHashSet<>(firstSet);
        for (Record record : secondSet) {
            if (!result.remove(record)) {
                result.add(record);
            }
        }
        return new DBVector<>(result);
    }
}
