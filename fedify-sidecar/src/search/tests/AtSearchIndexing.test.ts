/**
 * Bluesky search indexing: local commits (at.commit.v1) and verified posts from other
 * Bluesky accounts (at.ingress.v1), in the shapes ActivityPods and the AT ingress publish.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ApSearchProjector } from '../projectors/ApSearchProjector.js';
import { AtSearchProjector } from '../projectors/AtSearchProjector.js';
import { PublicContentIndexWriter } from '../writer/PublicContentIndexWriter.js';
import { InMemoryOpenSearchClient } from '../writer/OpenSearchClient.js';
import { InMemorySearchDocAliasCache } from '../writer/SearchDocAliasCache.js';
import { DefaultSearchDedupService } from '../aliases/SearchDedupService.js';
import { SearchEventBus } from '../service/SearchEventBus.js';
import { createSearchIndexerService } from '../service/SearchIndexerService.js';
import type { SearchPublicDeleteV1, SearchPublicUpsertV1 } from '../events/SearchEvents.js';
import type { IdentityAliasResolver, ResolvedIdentity } from '../identity/IdentityAliasResolver.js';
import type { AtCommitV1 } from '../../at-adapter/events/AtRepoEvents.js';
import type { AtIngressEvent } from '../../at-adapter/ingress/AtIngressEvents.js';

const ALICE = 'did:plc:alice';
const CAROL = 'did:plc:carol';

/** Resolves every account as a local one with a canonical id, as the real resolver does for pod users. */
class LocalAccountResolver implements IdentityAliasResolver {
  async resolveByCanonicalId(id: string): Promise<ResolvedIdentity> { return { canonicalId: id }; }
  async resolveByApUri(uri: string): Promise<ResolvedIdentity> { return { canonicalId: 'acct-1', apUri: uri }; }
  async resolveByAtDid(did: string): Promise<ResolvedIdentity> { return { canonicalId: 'acct-1', atDid: did }; }
}

function buildPipeline() {
  const osClient = new InMemoryOpenSearchClient();
  const aliasCache = new InMemorySearchDocAliasCache();
  const writer = new PublicContentIndexWriter(osClient, aliasCache, new DefaultSearchDedupService(aliasCache));
  const bus = new SearchEventBus();
  bus.on('search.public.upsert.v1', async (p) => writer.onUpsert(p as SearchPublicUpsertV1));
  bus.on('search.public.delete.v1', async (p) => writer.onDelete(p as SearchPublicDeleteV1));
  const resolver = new LocalAccountResolver();
  return {
    osClient,
    at: new AtSearchProjector(resolver, bus),
    ap: new ApSearchProjector(resolver, bus),
  };
}

/** A commit as ActivityPods publishes it to at.commit.v1 (atproto.service.js). */
function localCommit(
  op: { action: 'create' | 'update' | 'delete'; rkey: string; record?: Record<string, unknown>; collection?: string },
): AtCommitV1 {
  const collection = op.collection ?? 'app.bsky.feed.post';
  return {
    did: ALICE,
    canonicalAccountId: 'acct-1',
    repoVersion: 3,
    rev: '3lrev',
    commitCid: 'bafycommit',
    prevCommitCid: null,
    ops: [{
      action: op.action,
      collection,
      rkey: op.rkey,
      uri: `at://${ALICE}/${collection}/${op.rkey}`,
      cid: op.action === 'delete' ? undefined : 'bafyrecord',
      ...(op.record ? { record: op.record } : {}),
    }],
    emittedAt: '2026-12-17T10:00:00.000Z',
  } as unknown as AtCommitV1;
}

/** A verified event from another Bluesky account, as the AT ingress publishes it to at.ingress.v1. */
function ingressEvent(overrides: Partial<AtIngressEvent> = {}, commit: Partial<NonNullable<AtIngressEvent['commit']>> = {}): AtIngressEvent {
  return {
    seq: 42,
    did: CAROL,
    eventType: '#commit',
    verifiedAt: '2026-12-17T10:00:00.000Z',
    source: 'wss://jetstream.example',
    commit: {
      rev: '3lrev',
      operation: 'create',
      collection: 'app.bsky.feed.post',
      rkey: '3lcarol1',
      cid: 'bafycarol',
      record: {
        $type: 'app.bsky.feed.post',
        text: 'Hello from Bluesky #fediverse',
        facets: [{ index: { byteStart: 19, byteEnd: 29 }, features: [{ $type: 'app.bsky.richtext.facet#tag', tag: 'fediverse' }] }],
        createdAt: '2026-12-17T09:59:00.000Z',
      },
      signatureValid: true,
      ...commit,
    },
    ...overrides,
  };
}

describe('Bluesky search indexing — local commits (at.commit.v1)', () => {
  it('indexes a post under its at:// address, not its bare record key', async () => {
    const { osClient, at } = buildPipeline();
    await at.onAtCommitEvent(localCommit({
      action: 'create',
      rkey: '3lpost1',
      record: { $type: 'app.bsky.feed.post', text: 'First post', createdAt: '2026-12-17T09:00:00.000Z' },
    }), 'local');

    const docs = osClient.getAll();
    expect(docs).toHaveLength(1);
    expect(docs[0]!.stableDocId).toBe(`at:at://${ALICE}/app.bsky.feed.post/3lpost1`);
    expect(docs[0]!.sourceKind).toBe('local');
    expect(docs[0]!.at?.cid).toBe('bafyrecord');
    expect(docs[0]!.author?.did).toBe(ALICE);
    expect(docs[0]!.text).toBe('First post');
  });

  it('removes a deleted post from search', async () => {
    const { osClient, at } = buildPipeline();
    await at.onAtCommitEvent(localCommit({
      action: 'create',
      rkey: '3lpost2',
      record: { text: 'Soon gone', createdAt: '2026-12-17T09:00:00.000Z' },
    }), 'local');
    await at.onAtCommitEvent(localCommit({ action: 'delete', rkey: '3lpost2' }), 'local');

    const doc = await osClient.get(`at:at://${ALICE}/app.bsky.feed.post/3lpost2`);
    expect(doc?.isDeleted).toBe(true);
  });

  it('merges a bridged post with its ActivityPub copy, and deletes the merged document', async () => {
    const { osClient, at, ap } = buildPipeline();
    const noteId = 'https://pod.example/alice/notes/1';
    await ap.onApFirehoseEvent({
      origin: 'local',
      activity: {
        type: 'Create',
        actor: 'https://pod.example/alice',
        object: { type: 'Note', id: noteId, content: 'Cross-posted', to: ['https://www.w3.org/ns/activitystreams#Public'] },
      },
    });
    await at.onAtCommitEvent(localCommit({
      action: 'create',
      rkey: '3lbridged',
      record: { text: 'Cross-posted', createdAt: '2026-12-17T09:00:00.000Z', _bridgeCanonicalRefId: noteId },
    }), 'local');

    const docs = osClient.getAll();
    expect(docs).toHaveLength(1);
    expect(docs[0]!.protocolPresence).toEqual(expect.arrayContaining(['ap', 'at']));

    await at.onAtCommitEvent(localCommit({ action: 'delete', rkey: '3lbridged' }), 'local');
    expect(osClient.getAll()[0]!.isDeleted).toBe(true);
  });

  it('skips likes, reposts and follows', async () => {
    const { osClient, at } = buildPipeline();
    for (const collection of ['app.bsky.feed.like', 'app.bsky.feed.repost', 'app.bsky.graph.follow']) {
      await at.onAtCommitEvent(localCommit({
        action: 'create',
        rkey: `3l${collection.length}`,
        collection,
        record: { subject: { uri: 'at://did:plc:bob/app.bsky.feed.post/1', cid: 'bafy' }, createdAt: '2026-12-17T09:00:00.000Z' },
      }), 'local');
    }
    expect(osClient.getAll()).toHaveLength(0);
  });
});

describe('Bluesky search indexing — other accounts (at.ingress.v1)', () => {
  it('indexes a verified post from another Bluesky account', async () => {
    const { osClient, at } = buildPipeline();
    await at.onAtIngressEvent(ingressEvent());

    const docs = osClient.getAll();
    expect(docs).toHaveLength(1);
    expect(docs[0]!.stableDocId).toBe(`at:at://${CAROL}/app.bsky.feed.post/3lcarol1`);
    expect(docs[0]!.sourceKind).toBe('remote');
    expect(docs[0]!.protocolPresence).toEqual(['at']);
    expect(docs[0]!.at?.cid).toBe('bafycarol');
    expect(docs[0]!.text).toBe('Hello from Bluesky #fediverse');
    expect(docs[0]!.tags).toContain('fediverse');
  });

  it('removes a post its author deleted', async () => {
    const { osClient, at } = buildPipeline();
    await at.onAtIngressEvent(ingressEvent());
    await at.onAtIngressEvent(ingressEvent({}, { operation: 'delete', cid: null, record: null }));

    expect(osClient.getAll()[0]!.isDeleted).toBe(true);
  });

  it('ignores identity and account events, and posts without a record', async () => {
    const { osClient, at } = buildPipeline();
    await at.onAtIngressEvent(ingressEvent({ eventType: '#identity', commit: undefined, identity: { didDocument: {} } }));
    await at.onAtIngressEvent(ingressEvent({ eventType: '#account', commit: undefined, account: { active: false, status: 'deactivated' } }));
    await at.onAtIngressEvent(ingressEvent({}, { record: null }));
    expect(osClient.getAll()).toHaveLength(0);
  });
});

describe('SearchIndexerService — Bluesky topics', () => {
  const VARS = [
    'SEARCH_INDEXER_INDEX_ATPROTO',
    'SEARCH_INDEXER_AT_COMMIT_TOPIC',
    'SEARCH_INDEXER_AT_INGRESS_TOPIC',
    'PROTOCOL_BRIDGE_AT_COMMIT_TOPIC',
    'PROTOCOL_BRIDGE_AT_VERIFIED_INGRESS_TOPIC',
  ];
  let saved: Record<string, string | undefined>;

  beforeEach(() => {
    saved = Object.fromEntries(VARS.map((name) => [name, process.env[name]]));
    for (const name of VARS) delete process.env[name];
  });
  afterEach(() => {
    for (const name of VARS) {
      if (saved[name] === undefined) delete process.env[name];
      else process.env[name] = saved[name];
    }
  });

  const build = () => createSearchIndexerService({ searchBackend: 'opensearch' });

  it('reads the Bluesky topics by default', () => {
    expect(build().subscribedTopics()).toEqual(['ap.firehose.v1', 'ap.tombstones.v1', 'at.commit.v1', 'at.ingress.v1']);
  });

  it('follows the protocol bridge topic names, and its own names take precedence', () => {
    process.env['PROTOCOL_BRIDGE_AT_COMMIT_TOPIC'] = 'bridge.commit';
    process.env['PROTOCOL_BRIDGE_AT_VERIFIED_INGRESS_TOPIC'] = 'bridge.ingress';
    process.env['SEARCH_INDEXER_AT_INGRESS_TOPIC'] = 'search.ingress';
    expect(build().subscribedTopics()).toEqual(['ap.firehose.v1', 'ap.tombstones.v1', 'bridge.commit', 'search.ingress']);
  });

  it('leaves Bluesky out when switched off, or one topic out when set to empty', () => {
    process.env['SEARCH_INDEXER_INDEX_ATPROTO'] = 'false';
    expect(build().subscribedTopics()).toEqual(['ap.firehose.v1', 'ap.tombstones.v1']);

    delete process.env['SEARCH_INDEXER_INDEX_ATPROTO'];
    process.env['SEARCH_INDEXER_AT_INGRESS_TOPIC'] = '';
    expect(build().subscribedTopics()).toEqual(['ap.firehose.v1', 'ap.tombstones.v1', 'at.commit.v1']);
  });

  it('sends each Bluesky topic to the matching handler and leaves ActivityPub topics alone', async () => {
    const service = build();
    const projector = (service as any).atProjector as AtSearchProjector;
    const onCommit = vi.spyOn(projector, 'onAtCommitEvent').mockResolvedValue();
    const onIngress = vi.spyOn(projector, 'onAtIngressEvent').mockResolvedValue();

    expect(await service.indexBlueskyMessage('at.commit.v1', { did: ALICE })).toBe(true);
    expect(onCommit).toHaveBeenCalledWith({ did: ALICE }, 'local');
    expect(await service.indexBlueskyMessage('at.ingress.v1', { did: CAROL })).toBe(true);
    expect(onIngress).toHaveBeenCalledWith({ did: CAROL });
    expect(await service.indexBlueskyMessage('ap.firehose.v1', {})).toBe(false);
    expect(onCommit).toHaveBeenCalledTimes(1);
    expect(onIngress).toHaveBeenCalledTimes(1);
  });
});
