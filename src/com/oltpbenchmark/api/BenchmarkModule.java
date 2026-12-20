/******************************************************************************
 *  Copyright 2015 by OLTPBenchmark Project                                   *
 *                                                                            *
 *  Licensed under the Apache License, Version 2.0 (the "License");           *
 *  you may not use this file except in compliance with the License.          *
 *  You may obtain a copy of the License at                                   *
 *                                                                            *
 *    http://www.apache.org/licenses/LICENSE-2.0                              *
 *                                                                            *
 *  Unless required by applicable law or agreed to in writing, software       *
 *  distributed under the License is distributed on an "AS IS" BASIS,         *
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  *
 *  See the License for the specific language governing permissions and       *
 *  limitations under the License.                                            *
 ******************************************************************************/


package com.oltpbenchmark.api;

import java.sql.*;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.oltpbenchmark.benchmarks.tpcc.TPCCConfig;
import com.oltpbenchmark.benchmarks.tpcc.procedures.*;
import com.oltpbenchmark.schema.SchemaManager;
import com.oltpbenchmark.schema.SchemaManagerFactory;
import com.yugabyte.ysql.YBClusterAwareDataSource;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import org.apache.log4j.Logger;

import com.oltpbenchmark.WorkloadConfiguration;
import com.oltpbenchmark.api.Loader.LoaderThread;
import com.oltpbenchmark.util.ThreadUtil;

/**
 * Base class for all benchmark implementations
 */
public class BenchmarkModule {
    private static final Logger LOG = Logger.getLogger(BenchmarkModule.class);

    /**
     * Each benchmark must put their all of the DBMS-specific DDLs
     * in this directory.
     */
    public static final String DDLS_DIR = "ddls";

    // EXPERIMENT (chaos rebalance): hard-coded so the chaos pipeline only needs the branch name.
    // Idle connections beyond the floor are closed, so the pool shrinks toward the connections in use
    // and regrows under load. Regrown connections are placed by the smart driver at open time.
    private static final String EXP_MINIMUM_IDLE = "20";
    private static final String EXP_IDLE_TIMEOUT_MS = "60000";
    private static final String EXP_MAX_LIFETIME_MS = "1800000";
    // Same as run 16681656 (driver default is 300s).
    private static final String EXP_YB_SERVERS_REFRESH_INTERVAL_SECS = "60";
    private static final long EXP_POOL_STATS_INTERVAL_SECS = 30;

    /**
     * The identifier for this benchmark
     */
    protected final String benchmarkName;

    /**
     * The workload configuration for this benchmark invocation
     */
    protected final WorkloadConfiguration workConf;

    /**
     * A single Random object that should be re-used by all a benchmark's components
     */
    private final Random rng = new Random();

    public BenchmarkModule(WorkloadConfiguration workConf) {
        assert (workConf != null) : "The WorkloadConfiguration instance is null.";

        this.benchmarkName = "tpcc";
        this.workConf = workConf;
        if (workConf.getNeedsExecution()) {
            try {
                createDataSource();
            } catch (Exception e) {
                LOG.error("Failed to create Data source", e);
                throw e;
            }
        }
    }

    private final List<HikariDataSource> listDataSource = new ArrayList<>();
    /**
     * Creates a data source for the benchmark.
     * @throws RuntimeException if the pool creation fails
     */
    public void createDataSource() {
        int numConnections =
            (workConf.getNumDBConnections() + workConf.getNodes().size() - 1) / workConf.getNodes().size();
        for (String ip : workConf.getNodes()) {
            // Sleep for some time so as to allow the postgres process to cache the system information.
            if (listDataSource.size() != 0) {
                ThreadUtil.sleep(5000);
            }
            Properties props = new Properties();
            if(workConf.getDBType().equals("yugabyte")){
                props.setProperty("dataSourceClassName", "com.yugabyte.ysql.YBClusterAwareDataSource");
                // Cluster topology is only discovered once a connection succeeds, so a single
                // unreachable contact point leaves the driver with nowhere else to try.
                String additionalEndpoints = workConf.getNodes().stream()
                        .filter(node -> !node.equals(ip))
                        .map(node -> node + ":" + workConf.getPort())
                        .collect(Collectors.joining(","));
                if (!additionalEndpoints.isEmpty()) {
                    props.setProperty("dataSource.additionalEndpoints", additionalEndpoints);
                }
                props.setProperty("dataSource.ybServersRefreshInterval", EXP_YB_SERVERS_REFRESH_INTERVAL_SECS);
            } else {
                props.setProperty("dataSourceClassName", "org.postgresql.ds.PGSimpleDataSource");
            }
            //props.setProperty("dataSource.serverNames", ip);
            props.setProperty("dataSource.serverName", ip);
            props.setProperty("dataSource.portNumber", Integer.toString(workConf.getPort()));
            props.setProperty("dataSource.user", workConf.getDBUsername());
            props.setProperty("dataSource.password", workConf.getDBPassword());
            props.setProperty("dataSource.databaseName", workConf.getDBName());
            props.setProperty("maximumPoolSize", Integer.toString(numConnections));
            props.setProperty("connectionTimeout", Integer.toString(workConf.getHikariConnectionTimeout()));
            props.setProperty("maxLifetime", EXP_MAX_LIFETIME_MS);
            props.setProperty("minimumIdle", EXP_MINIMUM_IDLE);
            props.setProperty("idleTimeout", EXP_IDLE_TIMEOUT_MS);
            props.setProperty("dataSource.reWriteBatchedInserts", "true");

            if (workConf.getSslCert() != null && workConf.getSslCert().length() > 0) {
              assert(workConf.getSslKey().length() > 0) : "The SSL key is empty.";
              props.put("dataSource.sslmode", "require");
              props.put("dataSource.sslcert", workConf.getSslCert());
              props.put("dataSource.sslkey", workConf.getSslKey());

            }
            HikariConfig config = new HikariConfig(props);
            if (workConf.getJdbcURL() != null && workConf.getJdbcURL().length()>0) {
              config.setJdbcUrl(workConf.getJdbcURL());
            }
            config.setTransactionIsolation(workConf.getIsolationString());
            LOG.info(String.format("Creating pool %d/%d, contact point %s:%d",
                    listDataSource.size() + 1, workConf.getNodes().size(), ip, workConf.getPort()));
            long poolStartMs = System.currentTimeMillis();
            // Failures are logged once by the constructor that calls this method.
            HikariDataSource ds = new HikariDataSource(config);
            listDataSource.add(ds);
            LOG.info(String.format("Pool for %s created in %d ms", ip, System.currentTimeMillis() - poolStartMs));

        }
        LOG.info(String.format("EXPERIMENT pool settings: maximumPoolSize=%d minimumIdle=%s idleTimeout=%sms " +
                        "maxLifetime=%sms ybServersRefreshInterval=%ss",
                numConnections, EXP_MINIMUM_IDLE, EXP_IDLE_TIMEOUT_MS, EXP_MAX_LIFETIME_MS,
                EXP_YB_SERVERS_REFRESH_INTERVAL_SECS));
        startPoolStatsLogger();
    }

    /**
     * EXPERIMENT: one INFO line per pool every 30s, so pool shrink/regrow can be lined up with
     * per-tserver metrics. Daemon thread, so it never holds the JVM open.
     */
    private void startPoolStatsLogger() {
        ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "hikari-pool-stats");
            t.setDaemon(true);
            return t;
        });
        exec.scheduleAtFixedRate(() -> {
            try {
                for (HikariDataSource ds : listDataSource) {
                    HikariPoolMXBean pool = ds.getHikariPoolMXBean();
                    if (pool == null) {
                        continue;
                    }
                    LOG.info(String.format("PoolStats %s total=%d active=%d idle=%d waiting=%d",
                            ds.getPoolName(), pool.getTotalConnections(), pool.getActiveConnections(),
                            pool.getIdleConnections(), pool.getThreadsAwaitingConnection()));
                }
            } catch (Throwable t) {
                LOG.debug("Pool stats logging failed: " + t.getMessage());
            }
        }, EXP_POOL_STATS_INTERVAL_SECS, EXP_POOL_STATS_INTERVAL_SECS, TimeUnit.SECONDS);
    }

    public final Connection makeConnection() throws SQLException {
        Connection conn =  null;
        if(workConf.getDBType().equals("yugabyte")) {
            YBClusterAwareDataSource ds = new YBClusterAwareDataSource();
            ds.setProperty("user", workConf.getDBUsername());
            ds.setProperty("password", workConf.getDBPassword());
            ds.setProperty("reWriteBatchedInserts", "true");

            if (workConf.getSslCert() != null && workConf.getSslCert().length() > 0) {
                assert (workConf.getSslKey().length() > 0) : "The SSL key is empty.";
                ds.setProperty("sslmode", "require");
                ds.setProperty("sslcert", workConf.getSslCert());
                ds.setProperty("sslkey", workConf.getSslKey());
            }
            int r = dataSourceCounter.getAndIncrement() % workConf.getNodes().size();
            String connectStr;
            if (workConf.getJdbcURL() != null && workConf.getJdbcURL().length() > 0) {
                connectStr = workConf.getJdbcURL();
            } else {
                connectStr = String.format("jdbc:yugabytedb://%s:%d/%s",
                        workConf.getNodes().get(r),
                        workConf.getPort(),
                        workConf.getDBName());
            }
            ds.setUrl(connectStr);
            conn = ds.getConnection();
        }
        else {
            java.util.Properties props = new java.util.Properties();
            props.put("user", workConf.getDBUsername());
            props.put("password", workConf.getDBPassword());
            props.put("reWriteBatchedInserts", "true");

            if (workConf.getSslCert() != null && workConf.getSslCert().length() > 0) {
                assert (workConf.getSslKey().length() > 0) : "The SSL key is empty.";
                props.put("sslmode", "require");
                props.put("sslcert", workConf.getSslCert());
                props.put("sslkey", workConf.getSslKey());
            }
            int r = dataSourceCounter.getAndIncrement() % workConf.getNodes().size();
            String connectStr;
            if (workConf.getJdbcURL() != null && workConf.getJdbcURL().length() > 0) {
                connectStr = workConf.getJdbcURL();
            } else {
                connectStr = String.format("jdbc:postgresql://%s:%d/%s",
                        workConf.getNodes().get(r),
                        workConf.getPort(),
                        workConf.getDBName());
            }
            conn = DriverManager.getConnection(connectStr, props);
        }
        return conn;
    }

    private static final AtomicInteger dataSourceCounter = new AtomicInteger(0);
    public final HikariDataSource getDataSource() {
        int r = dataSourceCounter.getAndIncrement() % workConf.getNodes().size();
        return listDataSource.get(r);
    }

    // --------------------------------------------------------------------------
    // IMPLEMENTING CLASS INTERFACE
    // --------------------------------------------------------------------------

    protected List<Worker> makeWorkersImpl() {
      ArrayList<Worker> workers = new ArrayList<>();
      try {
        List<Worker> terminals = createTerminals();
        workers.addAll(terminals);
      } catch (Exception e) {
        e.printStackTrace();
      }

      return workers;
    }

    protected Loader makeLoaderImpl() {
      return new Loader(this);
    }

    protected Package getProcedurePackageImpl() {
      return (NewOrder.class.getPackage());
    }

    // --------------------------------------------------------------------------
    // PUBLIC INTERFACE
    // --------------------------------------------------------------------------

    /**
     * Return the Random generator that should be used by all this benchmark's components
     */
    public Random rng() {
        return (this.rng);
    }

    public final List<Worker> makeWorkers() {
        return (this.makeWorkersImpl());
    }

    /**
     * Create the Benchmark Database
     * This is the main method used to create all the database
     * objects (e.g., table, indexes, etc) needed for this benchmark
     */
    public final void createDatabase() {
        try {
            Connection conn = makeConnection();
            SchemaManager schemaManager = SchemaManagerFactory.getSchemaManager(workConf, conn);
            schemaManager.create(workConf.getDBType());
            conn.close();
        } catch (SQLException ex) {
            throw new RuntimeException(String.format("Unexpected error when trying to create the %s database", this.benchmarkName), ex);
        }
    }

    /**
     * Invoke this benchmark's database loader.
     * We return the handle to Loader object that we created to do this.
     * You probably don't need it and can simply ignore. There are some
     * test cases that use it. That's why it's here.
     */
    public final void loadDatabase() {
        Loader loader = this.makeLoaderImpl();
        if (loader != null) {
            List<? extends LoaderThread> loaderThreads = loader.createLoaderThreads();
            if (loaderThreads != null) {
                int maxConcurrent = workConf.getLoaderThreads();
                assert (maxConcurrent > 0);
                if (LOG.isDebugEnabled())
                    LOG.debug(String.format("Starting %d %s.LoaderThreads [maxConcurrent=%d]",
                            loaderThreads.size(),
                            loader.getClass().getSimpleName(),
                            maxConcurrent));
                ThreadUtil.runNewPool(loaderThreads, maxConcurrent);

                if (!loader.getTableCounts().isEmpty()) {
                    LOG.info("Table Counts:\n" + loader.getTableCounts());
                }
            }
        }
        if (LOG.isDebugEnabled())
            LOG.debug(String.format("Finished loading the %s database",
                                    this.getBenchmarkName().toUpperCase()));
    }

    public final void clearDatabase() {
        try {
            Loader loader = this.makeLoaderImpl();
            if (loader != null) {
                Connection conn = listDataSource.get(0).getConnection();
                conn.setAutoCommit(false);
                loader.unload(conn);
                conn.commit();
            }
        } catch (SQLException ex) {
            throw new RuntimeException(String.format("Unexpected error when trying to delete the %s database", this.benchmarkName), ex);
        }
    }

    // --------------------------------------------------------------------------
    // UTILITY METHODS
    // --------------------------------------------------------------------------

    /**
     * Return the unique identifier for this benchmark
     */
    public final String getBenchmarkName() {
        return (this.benchmarkName);
    }

    @Override
    public final String toString() {
        return benchmarkName.toUpperCase();
    }

    /**
     * Initialize a TransactionType handle for the get procedure name and id
     * This should only be invoked a start-up time
     */
    public final TransactionType initTransactionType(String procName, int id) {
        if (id == TransactionType.INVALID_ID) {
            LOG.error(String.format("Procedure %s.%s cannot use the reserved id '%d' for %s",
                    this.benchmarkName, procName, id,
                    TransactionType.INVALID.getClass().getSimpleName()));
            return null;
        }

        Map<String, Class<? extends Procedure>> txnClasses = Stream
            .of(Delivery.class, NewOrder.class, OrderStatus.class, Payment.class, StockLevel.class)
            .collect(Collectors.toMap(Class::getCanonicalName, clazz -> clazz));

        Package pkg = this.getProcedurePackageImpl();
        assert (pkg != null) : "Null Procedure package for " + this.benchmarkName;
        String fullName = pkg.getName() + "." + procName;

        Class<? extends Procedure> procClass = txnClasses.get(fullName);
        assert (procClass != null) : "Unexpected Procedure name " + this.benchmarkName + "." + procName;
        // TODO -- just use factory pattern instead of reflection..
        return new TransactionType(procClass, id);
    }

    public final WorkloadConfiguration getWorkloadConfiguration() {
        return (this.workConf);
    }

    /**
     * Return a mapping from TransactionTypes to Procedure invocations
     */
    public Map<TransactionType, Procedure> getProcedures() {
        Map<TransactionType, Procedure> proc_xref = new HashMap<>();
        TransactionTypes txns = this.workConf.getTransTypes();

        if (txns != null) {
            for (TransactionType txn : txns) {
                Procedure proc = txn.getInstance();
                proc.initialize();
                proc_xref.put(txn, proc);
            } // FOR
        }
        if (proc_xref.isEmpty()) {
            LOG.warn("No procedures defined for " + this);
        }
        return (proc_xref);
    }

    protected ArrayList<Worker> createTerminals() {

      // The array 'terminals' contains a terminal associated to a {warehouse, district}.
      Worker[] terminals = new Worker[workConf.getTerminals()];

      int numWarehouses = workConf.getNumWarehouses();
      if (numWarehouses <= 0) {
        numWarehouses = 1;
      }
      int numTerminals = workConf.getTerminals();
      assert (numTerminals >= numWarehouses) :
        String.format("Insufficient number of terminals '%d' [numWarehouses=%d]",
                      numTerminals, numWarehouses);

      // TODO: This is currently broken: fix it!
      int warehouseOffset = Integer.getInteger("warehouseOffset", 1);
      assert warehouseOffset == 1;

      // We distribute terminals evenly across the warehouses
      // Eg. if there are 10 terminals across 7 warehouses, they
      // are distributed as
      // 1, 1, 2, 1, 2, 1, 2
      final double terminalsPerWarehouse = (double) numTerminals
          / numWarehouses;
      int workerId = 0;
      assert terminalsPerWarehouse >= 1;
      int k = 0;
      for (int w = workConf.getStartWarehouseIdForShard() - 1;
           w < numWarehouses + workConf.getStartWarehouseIdForShard() - 1;
           w++) {
        // Compute the number of terminals in *this* warehouse
        int lowerTerminalId = (int) (w * terminalsPerWarehouse);
        int upperTerminalId = (int) ((w + 1) * terminalsPerWarehouse);
        // protect against double rounding errors
        int w_id = w + 1;
        if (w_id == numWarehouses)
          upperTerminalId = numTerminals;
        int numWarehouseTerminals = upperTerminalId - lowerTerminalId;

        if (BenchmarkModule.LOG.isDebugEnabled())
          BenchmarkModule.LOG.debug(String.format("w_id %d = %d terminals [lower=%d / upper%d]",
                                  w_id, numWarehouseTerminals, lowerTerminalId, upperTerminalId));

        final double districtsPerTerminal =
          TPCCConfig.configDistPerWhse / (double) numWarehouseTerminals;
        assert districtsPerTerminal >= 1 :
          String.format("Too many terminals [districtsPerTerminal=%.2f, numWarehouseTerminals=%d]",
                        districtsPerTerminal, numWarehouseTerminals);
        for (int terminalId = 0; terminalId < numWarehouseTerminals; terminalId++) {
          int lowerDistrictId = (int) (terminalId * districtsPerTerminal);
          int upperDistrictId = (int) ((terminalId + 1) * districtsPerTerminal);
          if (terminalId + 1 == numWarehouseTerminals) {
            upperDistrictId = TPCCConfig.configDistPerWhse;
          }
          lowerDistrictId += 1;

          Worker terminal = new Worker(this, workerId++,
                                               w_id, lowerDistrictId, upperDistrictId);
          terminals[k++] = terminal;
        }
      }
      assert terminals[terminals.length - 1] != null;

      ArrayList<Worker> ret = new ArrayList<>();
      Collections.addAll(ret, terminals);
      return ret;
    }

    /**
       * Hack to support postgres-specific timestamps
       * @param time - millis since epoch
       * @return Timestamp
       */
    public Timestamp getTimestamp(long time) {
      return new Timestamp(time);
    }

    public void enableForeignKeys() throws Exception {
        Loader loader = new Loader(this);
        loader.EnableForeignKeyConstraints(makeConnection());
      }

    // This function creates SQL procedures that the execution would need. Currently we have procedures to update the
    // Stock table, and a procedure to get stock levels of items recently ordered.
    public void createSqlProcedures() throws Exception {
        try (Connection conn = makeConnection()) {
            SchemaManagerFactory.getSchemaManager(workConf, conn).createSqlProcedures();
        } catch (SQLException se) {
            BenchmarkModule.LOG.error(se.getMessage());
            throw se;
        }
    }

    public void test() throws Exception {
        Worker worker = new Worker(this, 1 /* worker_id */, 1, 1, 1);
        worker.test(makeConnection());
      }
}
