import { Migrator } from '@mikro-orm/migrations';
import { defineConfig, PostgreSqlDriver } from '@mikro-orm/postgresql';
import { parsePort } from './src/config/port';

export function createMikroOrmConfig() {
  return defineConfig({
    driver: PostgreSqlDriver,
    host: process.env.DB_HOST ?? 'localhost',
    port: parsePort('DB_PORT', process.env.DB_PORT, 5432),
    dbName: process.env.DB_NAME ?? 'wagering',
    user: process.env.DB_USER ?? 'wagering',
    password: process.env.DB_PASSWORD ?? 'wagering',
    entities: [],
    discovery: { warnWhenNoEntities: false },
    extensions: [Migrator],
    migrations: {
      path: 'dist/src/infrastructure/database/migrations',
      pathTs: 'src/infrastructure/database/migrations',
      glob: '!(*.d).{js,ts}',
      transactional: true,
      allOrNothing: true,
      emit: 'ts',
    },
  });
}

export default createMikroOrmConfig();
