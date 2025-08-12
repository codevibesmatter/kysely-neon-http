import { Dialect, Driver, DialectAdapter, Kysely, PostgresIntrospector, PostgresQueryCompiler, DatabaseConnection, TransactionSettings, CompiledQuery, QueryResult } from 'kysely';
import { NeonConfig } from '@neondatabase/serverless';

interface NeonHTTPDialectConfig {
    /**
     * PostgreSQL connection string
     * Can be either pooler or direct endpoint - will be auto-detected
     */
    connectionString: string;
    /**
     * Enable auto-detection of local development environment
     * @default true
     */
    autoDetect?: boolean;
    /**
     * Enable auto-routing: use pooler for queries, direct for DDL
     * Only applies to Neon cloud connections
     * @default true
     */
    autoRouting?: boolean;
    /**
     * Port for local Neon proxy (when auto-detected or manually configured)
     * @default 4444
     */
    localProxyPort?: number;
    /**
     * Path for local Neon proxy endpoint
     * @default '/sql'
     */
    localProxyPath?: string;
    /**
     * Manual override for fetch endpoint
     * If provided, disables auto-detection
     */
    fetchEndpoint?: string | ((host: string) => string);
    /**
     * Custom fetch function
     * @default globalThis.fetch
     */
    fetchFunction?: typeof fetch;
    /**
     * Additional Neon configuration
     */
    neonConfig?: Partial<NeonConfig>;
    /**
     * Enable debug logging
     * @default false
     */
    debug?: boolean;
}

declare class NeonHTTPDialect implements Dialect {
    private config;
    constructor(config: NeonHTTPDialectConfig);
    createDriver(): Driver;
    createAdapter(): DialectAdapter;
    createIntrospector(db: Kysely<any>): PostgresIntrospector;
    createQueryCompiler(): PostgresQueryCompiler;
}

declare class NeonHTTPDriver implements Driver {
    private config;
    private connectionPromise?;
    constructor(config: NeonHTTPDialectConfig);
    private configureNeon;
    private configureFetchEndpoint;
    private isLocalConnection;
    private extractLocalHost;
    init(): Promise<void>;
    private testConnection;
    private cleanConnectionString;
    acquireConnection(): Promise<DatabaseConnection>;
    beginTransaction(_connection: DatabaseConnection, _settings: TransactionSettings): Promise<void>;
    commitTransaction(_connection: DatabaseConnection): Promise<void>;
    rollbackTransaction(_connection: DatabaseConnection): Promise<void>;
    releaseConnection(_connection: DatabaseConnection): Promise<void>;
    destroy(): Promise<void>;
}

/**
 * Enhanced Neon HTTP connection that extracts more metadata from query results
 * Automatically routes DDL operations to direct endpoint and queries to pooler
 */
declare class NeonHTTPConnection implements DatabaseConnection {
    private sqlPooler;
    private sqlDirect;
    private config;
    private queryCount;
    private poolerEndpoint;
    private directEndpoint;
    constructor(config: NeonHTTPDialectConfig);
    private setupEndpoints;
    private isLocalConnection;
    private cleanConnectionString;
    executeQuery<R>(compiledQuery: CompiledQuery): Promise<QueryResult<R>>;
    private extractAffectedRows;
    private extractInsertId;
    private isDDLQuery;
    streamQuery<R>(compiledQuery: CompiledQuery, chunkSize?: number): AsyncIterableIterator<QueryResult<R>>;
}

export { NeonHTTPConnection, NeonHTTPDialect, NeonHTTPDriver };
export type { NeonHTTPDialectConfig };
