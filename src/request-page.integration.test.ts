import type { PostgresContainer } from '@yieldkit/pg/testing';

import { Effect } from 'effect';
import { SqlClient } from 'effect/sql';
import { afterAll, beforeAll, describe, expect, it } from 'vite-plus/test';

import {
  createDatabase,
  migrateJobs,
  runSql,
  startIntegrationPostgres,
} from './integration.fixture.ts';
import { pageUnfinishedRequests } from './storage.ts';

/**
 * Custom storage allows the test to catch accidental reads from the default table.
 */
const options = { schema: 'billing', prefix: 'queue' };

let postgres: PostgresContainer;

beforeAll(async () => {
  postgres = await startIntegrationPostgres();
});

afterAll(async () => {
  await postgres.stop();
});

describe('JobStorage.pageUnfinishedRequests', () => {
  it('filters unfinished dispatches and pages at microsecond and UUID boundaries', async () => {
    const url = await createDatabase(postgres, 'request_pages');
    await runSql(
      url,
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`CREATE SCHEMA billing`;
      }),
    );
    await migrateJobs(url, options);
    const query = {
      jobs: ['sync'],
      requestedAfter: new Date('2026-11-28T00:00:00.000Z'),
      requestedThrough: new Date('2026-11-28T00:00:01.000Z'),
      limit: 1,
    };
    const result = await runSql(
      url,
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`
          INSERT INTO billing.queue_requests
            (id, job, execution_id, requested_at, picked_at, finished_at, run_key)
          SELECT id::uuid, job, execution_id, requested_at::timestamptz,
                 picked_at::timestamptz, finished_at::timestamptz, run_key
          FROM (VALUES
            ('00000000-0000-4000-8000-000000000003', 'sync', 'first',
             '2026-11-28 00:00:00.000001+00', NULL, NULL, 'a'),
            ('00000000-0000-4000-8000-000000000001', 'sync', 'second',
             '2026-11-28 00:00:00.000002+00', '2026-11-28 00:01:00+00', NULL, 'b'),
            ('00000000-0000-4000-8000-000000000002', 'sync', 'third',
             '2026-11-28 00:00:00.000002+00', NULL, NULL, NULL),
            ('00000000-0000-4000-8000-000000000004', 'sync', 'through',
             '2026-11-28 00:00:01+00', NULL, NULL, NULL),
            ('00000000-0000-4000-8000-000000000005', 'sync', 'at-start',
             '2026-11-28 00:00:00+00', NULL, NULL, NULL),
            ('00000000-0000-4000-8000-000000000006', 'sync', 'after-end',
             '2026-11-28 00:00:01.000001+00', NULL, NULL, NULL),
            ('00000000-0000-4000-8000-000000000007', 'sync', NULL,
             '2026-11-28 00:00:00.000001+00', NULL, NULL, NULL),
            ('00000000-0000-4000-8000-000000000008', 'sync', 'finished',
             '2026-11-28 00:00:00.000001+00', NULL, '2026-11-28 00:01:00+00', NULL),
            ('00000000-0000-4000-8000-000000000009', 'other', 'different-job',
             '2026-11-28 00:00:00.000001+00', NULL, NULL, NULL)
          ) AS fixture(id, job, execution_id, requested_at, picked_at, finished_at, run_key)
        `;
        const pages = [];
        let cursor: string | undefined;
        for (let index = 0; index < 4; index += 1) {
          const page = yield* pageUnfinishedRequests({ ...query, cursor }, options);
          pages.push(page);
          cursor = page.nextCursor ?? undefined;
        }

        const empty = yield* pageUnfinishedRequests({ ...query, jobs: [] }, options);
        const invalid = yield* Effect.flip(
          pageUnfinishedRequests({ ...query, cursor: 'invalid' }, options),
        );
        return { pages, empty, invalid };
      }),
    );
    expect(result.pages.flatMap((page) => page.requests.map((row) => row.executionId))).toEqual([
      'first',
      'second',
      'third',
      'through',
    ]);
    expect(result.pages[1]?.requests[0]?.pickedAt).toBeInstanceOf(Date);
    expect(result.pages[2]?.requests[0]?.runKey).toBeNull();
    expect(result.pages[3]?.nextCursor).toBeNull();
    expect(result.empty).toEqual({ requests: [], nextCursor: null });
    expect(result.invalid).toMatchObject({ _tag: 'InvalidRequestCursor' });
  });
});
