package DB;

import DB.config.ConfigStore;
import DB.storage.TableLayout;
import DB.storage.TableRepository;

import java.io.File;
import java.io.IOException;
import java.text.ParseException;
import java.util.Hashtable;
import java.util.Iterator;

public class DBApp {
    private static final int DEFAULT_MAX_ROWS_PER_PAGE = 200;
    private static final int DEFAULT_MAX_ENTRIES_PER_NODE = 4;

    public static int maxRecordsCountPage = DEFAULT_MAX_ROWS_PER_PAGE;
    public static int maxEntriesCountNode = DEFAULT_MAX_ENTRIES_PER_NODE;
    public static String rootPath = new File(System.getProperty("user.dir")).getAbsolutePath();
    public static String selectedDBName = null;
    public static String DATE_FORMAT = "yyyy-MM-dd";
    public static File currentDBFile = null;
    public static File currentConfigFile = null;

    public static final String DB_DIRECTORY_PROPERTY = "smpl.db.dir";

    public DBApp() {
        String configuredDirectory = System.getProperty(DB_DIRECTORY_PROPERTY, "src/main/resources");
        selectedDBName = configuredDirectory;
        File configuredFile = new File(configuredDirectory);
        currentDBFile = configuredFile.isAbsolute() ? configuredFile : new File(rootPath, configuredDirectory);
        currentConfigFile = new TableLayout(currentDBFile).configFile();
        ConfigStore config = new ConfigStore(currentConfigFile);
        try {
            if (config.exists()) {
                maxRecordsCountPage = config.getMaxRecordsPerPage();
                maxEntriesCountNode = config.getMaxEntriesPerNode();
            } else {
                config.createDefaults(selectedDBName, DEFAULT_MAX_ROWS_PER_PAGE, DEFAULT_MAX_ENTRIES_PER_NODE);
                maxRecordsCountPage = DEFAULT_MAX_ROWS_PER_PAGE;
                maxEntriesCountNode = DEFAULT_MAX_ENTRIES_PER_NODE;
            }
        } catch (IOException e) {
            throw new IllegalStateException("Could not initialize database configuration", e);
        }
    }

    public void init() {
        if (currentDBFile == null) {
            new DBApp();
        }
    }

    private static TableLayout layout() {
        return new TableLayout(currentDBFile);
    }

    private static ConfigStore configStore() {
        return new ConfigStore(currentConfigFile);
    }

    private static TableRepository repository() {
        return new TableRepository(layout());
    }

    public void createTable(String strTableName,
                            String strClusteringKeyColumn,
                            Hashtable<String, String> htblColNameType,
                            Hashtable<String, String> htblColNameMin,
                            Hashtable<String, String> htblColNameMax)
            throws DBAppException {
        String tableName = strTableName.toLowerCase();
        try {
            ConfigStore config = configStore();
            if (config.tableExists(tableName)) {
                System.err.println("The table \"" + tableName + "\" already exists in the database \""
                        + selectedDBName + "\"");
                return;
            }
            Table table = new Table(tableName, strClusteringKeyColumn, htblColNameType,
                    htblColNameMin, htblColNameMax);
            repository().save(tableName, table);
            config.registerTable(tableName);
            System.out.println("The table \"" + tableName + "\" has been added to the database \""
                    + selectedDBName + "\"");
        } catch (IOException e) {
            throw new DBAppException("Could not create table " + tableName + ": " + e.getMessage());
        }
    }

    public void getMaximumRecordsCountPage() {
        try {
            maxRecordsCountPage = configStore().getMaxRecordsPerPage();
        } catch (IOException e) {
            throw new IllegalStateException("Could not read maximum records per page", e);
        }
    }

    public void getmaxEntriesCountNode() {
        try {
            maxEntriesCountNode = configStore().getMaxEntriesPerNode();
        } catch (IOException e) {
            throw new IllegalStateException("Could not read maximum entries per node", e);
        }
    }

    public void createIndex(String strTableName, String[] strarrColName)
            throws DBAppException, IOException, ClassNotFoundException, ParseException {
        if (strarrColName.length != 3) {
            throw new DBAppException("There must be three columns in order to create the index.");
        }
        String tableName = strTableName.toLowerCase();
        if (!tableExists(tableName)) {
            throw new DBAppException("The table \"" + tableName + "\" does not exist in the database \""
                    + selectedDBName + "\"");
        }
        Table table = getTable(tableName);
        table.createIndex(tableName, strarrColName);
        repository().save(tableName, table);
    }

    public void serilizeTable(String strTableName, Table table) throws IOException, ClassNotFoundException {
        repository().save(strTableName.toLowerCase(), table);
    }

    public void serializeTable(String strTableName, Table table) throws IOException {
        repository().save(strTableName.toLowerCase(), table);
    }

    public void insertIntoTable(String strTableName, Hashtable<String, Object> htblColNameValue)
            throws DBAppException {
        String tableName = strTableName.toLowerCase();
        requireTable(tableName);
        try {
            Table table = getTable(tableName);
            table.insertIntoTable(tableName, htblColNameValue);
            repository().save(tableName, table);
        } catch (IOException | ClassNotFoundException | ParseException | CloneNotSupportedException e) {
            throw new DBAppException("Insert failed: " + e.getMessage());
        }
    }

    public void updateTable(String strTableName,
                            String strClusteringKeyValue,
                            Hashtable<String, Object> htblColNameValue)
            throws DBAppException {
        if ("null".equals(strClusteringKeyValue)) {
            throw new DBAppException("the clustering key must be inserterd");
        }
        String tableName = strTableName.toLowerCase();
        requireTable(tableName);
        try {
            Table table = getTable(tableName);
            table.updateTable(tableName, strClusteringKeyValue, htblColNameValue);
            repository().save(tableName, table);
        } catch (IOException | ClassNotFoundException | CloneNotSupportedException e) {
            throw new DBAppException("Update failed: " + e.getMessage());
        }
    }

    public void deleteFromTable(String strTableName, Hashtable<String, Object> htblColNameValue)
            throws DBAppException {
        String tableName = strTableName.toLowerCase();
        requireTable(tableName);
        try {
            Table table = getTable(tableName);
            table.deleteFromTable(tableName, htblColNameValue);
            repository().save(tableName, table);
        } catch (IOException | ClassNotFoundException | ParseException | CloneNotSupportedException e) {
            throw new DBAppException("Delete failed: " + e.getMessage());
        }
    }

    public Iterator selectFromTable(SQLTerm[] arrSQLTerms, String[] strarrOperators) throws DBAppException {
        if (arrSQLTerms == null || arrSQLTerms.length == 0) {
            throw new DBAppException("No SQL terms provided");
        }
        String tableName = arrSQLTerms[0]._strTableName.toLowerCase();
        requireTable(tableName);
        try {
            Table table = getTable(tableName);
            return table.selectFromTable(tableName, arrSQLTerms, strarrOperators).iterator();
        } catch (IOException | ClassNotFoundException | ParseException e) {
            throw new DBAppException("Select failed: " + e.getMessage());
        }
    }

    public String printTable(String strTableName) throws IOException, DBAppException {
        String tableName = strTableName.toLowerCase();
        requireTable(tableName);
        Table table = getTable(tableName);
        return table.toString();
    }

    public Iterator parseSQL(StringBuffer strbufSQL) throws DBAppException {
        return SQLParser.parse(strbufSQL, this);
    }

    public int getTableLength(String tableName) throws DBAppException {
        return getTable(tableName).getSize();
    }

    public static Table getTable(String tableName) throws DBAppException {
        try {
            return repository().load(tableName.toLowerCase());
        } catch (Exception e) {
            throw new DBAppException("Problem loading table: " + tableName);
        }
    }

    private static boolean tableExists(String tableName) {
        try {
            return configStore().tableExists(tableName);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read database config", e);
        }
    }

    private static void requireTable(String tableName) throws DBAppException {
        if (!tableExists(tableName)) {
            throw new DBAppException("The table \"" + tableName + "\" does not exist in the database \""
                    + selectedDBName + "\"");
        }
    }
}
