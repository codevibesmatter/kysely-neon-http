'use strict';

const kysely = require('kysely');
const serverless = require('@neondatabase/serverless');

class NeonHTTPConnection {
  sqlPooler;
  // For queries (pooler endpoint)
  sqlDirect;
  // For DDL (direct endpoint)  
  config;
  queryCount = 0;
  poolerEndpoint;
  directEndpoint;
  constructor(config) {
    this.config = config;
    const { pooler, direct } = this.setupEndpoints(config.connectionString);
    this.poolerEndpoint = pooler;
    this.directEndpoint = direct;
    this.sqlPooler = serverless.neon(this.cleanConnectionString(pooler), { fullResults: true });
    this.sqlDirect = serverless.neon(this.cleanConnectionString(direct), { fullResults: true });
  }
  setupEndpoints(connectionString) {
    if (this.isLocalConnection(connectionString)) {
      return { pooler: connectionString, direct: connectionString };
    }
    if (this.config.autoRouting === false) {
      return { pooler: connectionString, direct: connectionString };
    }
    const url = new URL(connectionString.replace(/^postgres(ql)?:/, "https:"));
    const hostname = url.hostname;
    if (hostname.includes("-pooler")) {
      const directHostname = hostname.replace("-pooler", "");
      const directUrl = new URL(url.toString());
      directUrl.hostname = directHostname;
      return {
        pooler: connectionString,
        direct: directUrl.toString().replace(/^https:/, "postgresql:")
      };
    } else {
      const parts = hostname.split(".");
      if (parts.length >= 2) {
        const [endpointPart, ...rest] = parts;
        const poolerHostname = `${endpointPart}-pooler.${rest.join(".")}`;
        const poolerUrl = new URL(url.toString());
        poolerUrl.hostname = poolerHostname;
        return {
          pooler: poolerUrl.toString().replace(/^https:/, "postgresql:"),
          direct: connectionString
        };
      }
    }
    return { pooler: connectionString, direct: connectionString };
  }
  isLocalConnection(connectionString) {
    return connectionString.includes("db.localtest.me") || connectionString.includes("localhost") || connectionString.includes("127.0.0.1");
  }
  cleanConnectionString(connectionString) {
    if (connectionString.includes("db.localtest.me")) {
      return connectionString.replace(/:(\d+)/, "");
    }
    return connectionString;
  }
  async executeQuery(compiledQuery) {
    const { sql: queryText, parameters } = compiledQuery;
    const queryId = ++this.queryCount;
    const isDDL = this.isDDLQuery(queryText);
    const endpoint = isDDL ? "direct" : "pooler";
    const sql = isDDL ? this.sqlDirect : this.sqlPooler;
    if (this.config.debug) {
      console.log(`[NeonHTTP Query #${queryId}]`, {
        query: queryText.substring(0, 100),
        paramCount: parameters?.length || 0,
        endpoint
      });
    }
    const startTime = Date.now();
    try {
      const result = await sql.query(queryText, parameters);
      const duration = Date.now() - startTime;
      if (this.config.debug) {
        console.log(`[NeonHTTP Query #${queryId}] Completed in ${duration}ms`, {
          command: result.command,
          rowCount: result.rowCount,
          fields: result.fields?.length
        });
      }
      const queryResult = {
        rows: result.rows,
        numAffectedRows: this.extractAffectedRows(result)
      };
      const insertId = this.extractInsertId(result);
      if (insertId !== void 0) {
        queryResult.insertId = insertId;
      }
      if (queryResult.numAffectedRows !== void 0) {
        queryResult.numChangedRows = queryResult.numAffectedRows;
      }
      return queryResult;
    } catch (error) {
      const duration = Date.now() - startTime;
      if (this.config.debug) {
        console.error(`[NeonHTTP Query #${queryId}] Failed after ${duration}ms:`, error);
      }
      if (error instanceof Error) {
        const enhancedError = new Error(
          `NeonHTTPConnection query failed: ${error.message}
Query: ${queryText.substring(0, 200)}${queryText.length > 200 ? "..." : ""}`
        );
        if ("cause" in enhancedError) {
          enhancedError.cause = error;
        }
        throw enhancedError;
      }
      throw error;
    }
  }
  extractAffectedRows(result) {
    if (result.command === "SELECT") {
      return void 0;
    }
    if (result.command && ["INSERT", "UPDATE", "DELETE", "MERGE"].includes(result.command)) {
      return BigInt(result.rowCount || 0);
    }
    if (result.rows && result.rows.length > 0) {
      return BigInt(result.rows.length);
    }
    return void 0;
  }
  extractInsertId(result) {
    if (result.command === "INSERT" && result.rows?.length === 1) {
      const row = result.rows[0];
      if (row.id !== void 0 && typeof row.id === "number") {
        return BigInt(row.id);
      }
    }
    return void 0;
  }
  isDDLQuery(query) {
    const normalizedQuery = query.trim().toUpperCase();
    const ddlPatterns = [
      "CREATE ",
      "ALTER ",
      "DROP ",
      "TRUNCATE ",
      "RENAME ",
      "COMMENT ",
      "GRANT ",
      "REVOKE ",
      "ANALYZE ",
      "VACUUM ",
      "REINDEX ",
      "CLUSTER ",
      "REFRESH MATERIALIZED VIEW",
      "CREATE OR REPLACE",
      "SET ",
      "RESET ",
      "SHOW ",
      "COPY "
    ];
    return ddlPatterns.some((pattern) => normalizedQuery.startsWith(pattern));
  }
  async *streamQuery(compiledQuery, chunkSize) {
    const fullResult = await this.executeQuery(compiledQuery);
    if (chunkSize && fullResult.rows.length > chunkSize) {
      const rows = fullResult.rows;
      for (let i = 0; i < rows.length; i += chunkSize) {
        const chunk = rows.slice(i, i + chunkSize);
        yield {
          rows: chunk,
          // Only include metadata in first chunk
          ...i === 0 ? {
            numAffectedRows: fullResult.numAffectedRows,
            numChangedRows: fullResult.numChangedRows,
            insertId: fullResult.insertId
          } : {}
        };
      }
    } else {
      yield fullResult;
    }
  }
}

class NeonHTTPDriver {
  config;
  connectionPromise;
  constructor(config) {
    this.config = {
      autoDetect: true,
      autoRouting: true,
      ...config
    };
    this.configureNeon();
  }
  configureNeon() {
    if (this.config.neonConfig) {
      Object.assign(serverless.neonConfig, this.config.neonConfig);
    }
    if (this.config.fetchFunction) {
      serverless.neonConfig.fetchFunction = this.config.fetchFunction;
    } else {
      serverless.neonConfig.fetchFunction = fetch;
    }
    this.configureFetchEndpoint();
  }
  configureFetchEndpoint() {
    if (this.config.fetchEndpoint) {
      serverless.neonConfig.fetchEndpoint = this.config.fetchEndpoint;
      if (this.config.debug) {
        console.log("[NeonHTTPDriver] Using manual fetch endpoint");
      }
      return;
    }
    if (this.config.autoDetect === false) {
      if (this.config.debug) {
        console.log("[NeonHTTPDriver] Auto-detection disabled");
      }
      return;
    }
    const { connectionString } = this.config;
    if (this.isLocalConnection(connectionString)) {
      const port = this.config.localProxyPort ?? 4444;
      const path = this.config.localProxyPath ?? "/sql";
      const host = this.extractLocalHost(connectionString);
      serverless.neonConfig.fetchEndpoint = (neonHost) => {
        if (neonHost === host) {
          const endpoint = `http://${host}:${port}${path}`;
          if (this.config.debug) {
            console.log(`[NeonHTTPDriver] Auto-configured local proxy: ${endpoint}`);
          }
          return endpoint;
        }
        return `https://${neonHost}/sql`;
      };
    } else if (this.config.debug) {
      console.log("[NeonHTTPDriver] Using production Neon endpoint");
    }
  }
  isLocalConnection(connectionString) {
    return connectionString.includes("db.localtest.me") || connectionString.includes("localhost") || connectionString.includes("127.0.0.1");
  }
  extractLocalHost(connectionString) {
    const match = connectionString.match(/@([^:\/]+)/);
    return match ? match[1] : "db.localtest.me";
  }
  async init() {
    if (this.connectionPromise) {
      return this.connectionPromise;
    }
    this.connectionPromise = this.testConnection();
    return this.connectionPromise;
  }
  async testConnection() {
    const cleanConnectionString = this.cleanConnectionString(this.config.connectionString);
    const sql = serverless.neon(cleanConnectionString);
    try {
      await sql`SELECT 1 as test`;
      if (this.config.debug) {
        console.log("[NeonHTTPDriver] Connection test successful");
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      throw new Error(`NeonHTTPDriver: Failed to connect - ${message}`);
    }
  }
  cleanConnectionString(connectionString) {
    if (connectionString.includes("db.localtest.me")) {
      return connectionString.replace(/:(\d+)/, "");
    }
    return connectionString;
  }
  async acquireConnection() {
    return new NeonHTTPConnection(this.config);
  }
  async beginTransaction(_connection, _settings) {
    throw new Error(
      "NeonHTTPDriver: Transactions are not supported in HTTP mode. HTTP connections are stateless and cannot maintain transaction state."
    );
  }
  async commitTransaction(_connection) {
    throw new Error("NeonHTTPDriver: Transactions are not supported in HTTP mode");
  }
  async rollbackTransaction(_connection) {
    throw new Error("NeonHTTPDriver: Transactions are not supported in HTTP mode");
  }
  async releaseConnection(_connection) {
  }
  async destroy() {
    this.connectionPromise = void 0;
  }
}

class NeonHTTPDialect {
  config;
  constructor(config) {
    this.config = config;
  }
  createDriver() {
    return new NeonHTTPDriver(this.config);
  }
  createAdapter() {
    return new kysely.PostgresAdapter();
  }
  createIntrospector(db) {
    return new kysely.PostgresIntrospector(db);
  }
  createQueryCompiler() {
    return new kysely.PostgresQueryCompiler();
  }
}

exports.NeonHTTPConnection = NeonHTTPConnection;
exports.NeonHTTPDialect = NeonHTTPDialect;
exports.NeonHTTPDriver = NeonHTTPDriver;
