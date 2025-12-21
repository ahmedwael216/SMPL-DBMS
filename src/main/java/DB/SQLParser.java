package DB;

import DB.types.TypeRegistry;
import grammar.SQLiteLexer;
import grammar.SQLiteParser;
import grammar.SQLiteParserBaseListener;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.ParseTreeWalker;

import java.io.IOException;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;

public class SQLParser {
    private static final String DATE_PATTERN = "yyyy-MM-dd";

    public static Iterator parse(StringBuffer strbufSQL, DBApp db) throws DBAppException {
        CharStream charStream = CharStreams.fromString(strbufSQL.toString());
        SQLiteLexer lexer = new SQLiteLexer(charStream);
        CommonTokenStream tokenStream = new CommonTokenStream(lexer);
        SQLiteParser parser = new SQLiteParser(tokenStream);
        ParseTree tree = parser.parse();

        SqlListener listener = new SqlListener(db);
        ParseTreeWalker.DEFAULT.walk(listener, tree);
        if (listener.errorMessage != null) {
            throw new DBAppException("Wrong SQL statement: " + listener.errorMessage);
        }
        return listener.result;
    }

    private static class SqlListener extends SQLiteParserBaseListener {
        private final DBApp db;
        private String errorMessage;
        private Iterator result;

        SqlListener(DBApp db) {
            this.db = db;
        }

        private void fail(Exception e) {
            if (errorMessage == null) {
                errorMessage = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            }
        }

        @Override
        public void enterSelect_stmt(SQLiteParser.Select_stmtContext ctx) {
            try {
                String tableName = ctx.select_core(0).table_or_subquery(0).table_name().getText();
                SQLiteParser.ExprContext expression = ctx.select_core().get(0).expr().get(0);
                List<SQLTerm> termList = new ArrayList<>();
                List<String> operatorList = new ArrayList<>();
                collectConditions(expression, tableName, termList, operatorList);
                SQLTerm[] terms = termList.toArray(new SQLTerm[0]);
                String[] operators = operatorList.toArray(new String[0]);
                result = db.selectFromTable(terms, operators);
            } catch (Exception e) {
                fail(e);
            }
        }

        private void collectConditions(SQLiteParser.ExprContext expression, String tableName,
                                       List<SQLTerm> terms, List<String> operators)
                throws DBAppException, ParseException, IOException {
            if (expression.expr().size() == 2 && (expression.AND_() != null || expression.OR_() != null)) {
                collectConditions(expression.expr().get(0), tableName, terms, operators);
                operators.add(expression.AND_() != null ? "AND" : "OR");
                collectConditions(expression.expr().get(1), tableName, terms, operators);
            } else {
                terms.add(getSQLTerm(expression, tableName));
            }
        }

        @Override
        public void enterCreate_index_stmt(SQLiteParser.Create_index_stmtContext ctx) {
            try {
                String tableName = ctx.table_name().getText();
                String[] columnNames = new String[ctx.indexed_column().size()];
                for (int i = 0; i < ctx.indexed_column().size(); i++) {
                    columnNames[i] = ctx.indexed_column().get(i).getText();
                }
                db.createIndex(tableName, columnNames);
            } catch (Exception e) {
                fail(e);
            }
        }

        @Override
        public void enterCreate_table_stmt(SQLiteParser.Create_table_stmtContext ctx) {
            try {
                String tableName = ctx.table_name().getText();
                Hashtable<String, String> columnTypes = new Hashtable<>();
                Hashtable<String, String> min = new Hashtable<>();
                Hashtable<String, String> max = new Hashtable<>();
                String clusteringColumn = null;

                for (SQLiteParser.Column_defContext columnDef : ctx.column_def()) {
                    for (SQLiteParser.Column_constraintContext constraint : columnDef.column_constraint()) {
                        if (constraint.getText().equalsIgnoreCase("primarykey")) {
                            clusteringColumn = columnDef.column_name().getText();
                        } else {
                            throw new DBAppException("Unsupported column constraint: " + constraint.getText());
                        }
                    }
                    String sqlType = columnDef.type_name().getText();
                    columnTypes.put(columnDef.column_name().getText(), mapSqlType(sqlType));
                    min.put(columnDef.column_name().getText(), TypeRegistry.sqlMinValue(sqlType));
                    max.put(columnDef.column_name().getText(), TypeRegistry.sqlMaxValue(sqlType));
                }
                if (clusteringColumn == null) {
                    throw new DBAppException("Table must define a primary key");
                }
                db.createTable(tableName, clusteringColumn, columnTypes, min, max);
            } catch (Exception e) {
                fail(e);
            }
        }

        @Override
        public void enterUpdate_stmt(SQLiteParser.Update_stmtContext ctx) {
            try {
                String tableName = ctx.qualified_table_name().getText();
                Hashtable<String, Object> columnValues = new Hashtable<>();
                int size = ctx.column_name().size();
                for (int i = 0; i < size; i++) {
                    String columnName = ctx.column_name().get(i).getText();
                    columnValues.put(columnName,
                            getObjectValue(tableName, columnName, ctx.expr().get(i).getText()));
                }
                String clusteringKeyValue = ctx.expr(size).expr().get(1).getText();
                db.updateTable(tableName, stripQuotes(clusteringKeyValue), columnValues);
            } catch (Exception e) {
                fail(e);
            }
        }

        @Override
        public void enterInsert_stmt(SQLiteParser.Insert_stmtContext ctx) {
            try {
                String tableName = ctx.table_name().getText();
                Hashtable<String, Object> columnValues = new Hashtable<>();
                for (int i = 0; i < ctx.column_name().size(); i++) {
                    String columnName = ctx.column_name().get(i).getText();
                    columnValues.put(columnName,
                            getObjectValue(tableName, columnName, ctx.expr().get(i).getText()));
                }
                db.insertIntoTable(tableName, columnValues);
            } catch (Exception e) {
                fail(e);
            }
        }

        @Override
        public void enterDelete_stmt(SQLiteParser.Delete_stmtContext ctx) {
            try {
                String tableName = ctx.qualified_table_name().getText();
                Hashtable<String, Object> columnValues = new Hashtable<>();
                List<SQLiteParser.ExprContext> conditions = new ArrayList<>();
                flattenAndConditions(ctx.expr(), conditions);
                for (SQLiteParser.ExprContext condition : conditions) {
                    if (condition.expr().size() != 2 || condition.ASSIGN() == null) {
                        throw new DBAppException("Only equality conditions are supported in DELETE");
                    }
                    String columnName = condition.expr().get(0).getText();
                    String value = condition.expr().get(1).getText();
                    columnValues.put(columnName, getObjectValue(tableName, columnName, value));
                }
                db.deleteFromTable(tableName, columnValues);
            } catch (Exception e) {
                fail(e);
            }
        }

        private void flattenAndConditions(SQLiteParser.ExprContext expression,
                                          List<SQLiteParser.ExprContext> conditions)
                throws DBAppException {
            if (expression.AND_() != null && expression.expr().size() == 2) {
                flattenAndConditions(expression.expr().get(0), conditions);
                flattenAndConditions(expression.expr().get(1), conditions);
            } else if (expression.OR_() != null) {
                throw new DBAppException("OR/XOR are not supported in DELETE");
            } else {
                conditions.add(expression);
            }
        }

        @Override
        public void enterJoin_clause(SQLiteParser.Join_clauseContext ctx) {
            fail(new DBAppException("JOIN is not supported"));
        }

        @Override
        public void enterJoin_operator(SQLiteParser.Join_operatorContext ctx) {
            fail(new DBAppException("JOIN is not supported"));
        }

        @Override
        public void enterLimit_stmt(SQLiteParser.Limit_stmtContext ctx) {
            fail(new DBAppException("LIMIT is not supported"));
        }

        private String mapSqlType(String sqlType) {
            String lower = sqlType.toLowerCase();
            if (lower.equals("int")) {
                return TypeRegistry.INTEGER;
            }
            if (lower.equals("double")) {
                return TypeRegistry.DOUBLE;
            }
            if (lower.equals("date")) {
                return TypeRegistry.DATE;
            }
            if (lower.startsWith("varchar") || lower.equals("string")) {
                return TypeRegistry.STRING;
            }
            throw new IllegalArgumentException("Unsupported SQL type: " + sqlType);
        }

        private SQLTerm getSQLTerm(SQLiteParser.ExprContext expression, String tableName)
                throws DBAppException, ParseException, IOException {
            String columnName = expression.expr().get(0).getText();
            String value = expression.expr().get(1).getText();
            SQLTerm term = new SQLTerm();
            term._strTableName = tableName;
            term._strColumnName = columnName;
            term._strOperator = getOperand(expression);
            term._objValue = getObjectValue(tableName, columnName, value);
            return term;
        }

        private Object getObjectValue(String tableName, String columnName, String valueText)
                throws DBAppException, ParseException, IOException {
            Table table = db.getTable(tableName);
            String type = table.getKeyType(columnName);
            if (type == null) {
                throw new DBAppException("Column '" + columnName + "' does not exist in table '" + tableName + "'");
            }
            switch (TypeRegistry.normalize(type)) {
                case TypeRegistry.STRING:
                    return stripQuotes(valueText);
                case TypeRegistry.DATE:
                    return TypeRegistry.parseDate(stripQuotes(valueText));
                case TypeRegistry.INTEGER:
                    return Integer.parseInt(valueText);
                case TypeRegistry.DOUBLE:
                    return Double.parseDouble(valueText);
                default:
                    throw new DBAppException("Unsupported column type: " + type);
            }
        }

        private String stripQuotes(String value) {
            if (value.length() >= 2) {
                char first = value.charAt(0);
                char last = value.charAt(value.length() - 1);
                if ((first == '"' && last == '"') || (first == '\'' && last == '\'')) {
                    return value.substring(1, value.length() - 1);
                }
            }
            return value;
        }

        private String getOperand(SQLiteParser.ExprContext expression) {
            if (expression.ASSIGN() != null) {
                return "=";
            }
            if (expression.GT_EQ() != null) {
                return ">=";
            }
            if (expression.GT() != null) {
                return ">";
            }
            if (expression.LT_EQ() != null) {
                return "<=";
            }
            if (expression.LT() != null) {
                return "<";
            }
            if (expression.NOT_EQ1() != null) {
                return "!=";
            }
            return "";
        }
    }
}
