/**
 * V6.5 Phase 5.25: Unified Public Indexing Addendum
 *
 * AtSearchProjector
 * Consumes: at.commit.v1 (local), at.ingress.v1 (remote verified)
 * Outputs: search.public.upsert.v1, search.public.delete.v1
 */

import { SearchPublicUpsertV1, SearchPublicDeleteV1 } from '../events/SearchEvents.js';
import { IdentityAliasResolver } from '../identity/IdentityAliasResolver.js';
import { SearchDocIdStrategy } from '../identity/SearchDocIdStrategy.js';
import { EventPublisher } from '../../core-domain/events/CoreIdentityEvents.js';
import { AtCommitV1 } from '../../at-adapter/events/AtRepoEvents.js';
import type { AtIngressEvent } from '../../at-adapter/ingress/AtIngressEvents.js';
import { extractAtprotoTagsFromFacets, extractAtprotoTagsFromRecordTags } from '../../utils/hashtags.js';
import { extractEmojisFromText } from '../../utils/emojis.js';

export class AtSearchProjector {
  constructor(
    private readonly identityResolver: IdentityAliasResolver,
    private readonly eventPublisher: EventPublisher
  ) {}

  /**
   * Process an ATProto Commit event (local or remote)
   */
  async onAtCommitEvent(event: AtCommitV1, sourceKind: 'local' | 'remote'): Promise<void> {
    const did = event.did;
    
    // Resolve identity
    const identity = await this.identityResolver.resolveByAtDid(did);

    for (const op of event.ops) {
      // Only index app.bsky.feed.post
      if (op.collection !== 'app.bsky.feed.post') continue;

      const atUri = op.uri || `at://${did}/${op.collection}/${op.rkey}`;

      if (op.action === 'delete') {
        // Upserts record the at:// address as an alias, so it finds the document however it is keyed.
        const del: SearchPublicDeleteV1 = {
          stableDocId: SearchDocIdStrategy.forRemoteAt(atUri),
          reason: 'at_delete',
          deleteMode: 'soft',
          deletedAt: event.emittedAt || new Date().toISOString()
        };

        await this.eventPublisher.publish('search.public.delete.v1', del as any);
        continue;
      }

      // For create/update, we need the record
      // In a real implementation, the record might be in the event or we'd need to fetch it.
      // For Phase 5.25, we assume the record is attached to the op (like in AtRepoOpV1)
      // or we simulate it.
      const record: any = (op as any).record;
      if (!record) continue;

      // A local post's canonical id ties its Bluesky copy to its ActivityPub copy, so both land in
      // one document. Bridged records carry it as _bridgeCanonicalRefId. Without one, the post is
      // keyed by its at:// address.
      const canonicalRefId = sourceKind === 'local' ? localCanonicalRefId(op, record) : undefined;
      const stableDocId = canonicalRefId
        ? SearchDocIdStrategy.forLocal(canonicalRefId)
        : SearchDocIdStrategy.forRemoteAt(atUri);

      // Extract media
      let mediaCount = 0;
      if (record.embed) {
        if (record.embed.$type === 'app.bsky.embed.images' && record.embed.images) {
          mediaCount = record.embed.images.length;
        } else if (record.embed.$type === 'app.bsky.embed.video') {
          mediaCount = 1;
        } else if (record.embed.$type === 'app.bsky.embed.recordWithMedia' && record.embed.media) {
          if (record.embed.media.$type === 'app.bsky.embed.images' && record.embed.media.images) {
            mediaCount = record.embed.media.images.length;
          } else if (record.embed.media.$type === 'app.bsky.embed.video') {
            mediaCount = 1;
          }
        }
      }

      // ATProto hashtags can come from facets and post.tags.
      const tagsFromFacets = extractAtprotoTagsFromFacets(record.facets);
      const tagsFromRecord = extractAtprotoTagsFromRecordTags(record.tags);
      const tags = Array.from(new Set([...tagsFromFacets, ...tagsFromRecord]));
      const emojis = extractEmojisFromText(record.text || '');
      const replyToStableId = typeof record.reply?.parent?.uri === 'string'
        ? SearchDocIdStrategy.forRemoteAt(record.reply.parent.uri)
        : undefined;
      const quoteUri = extractQuotedAtUri(record.embed);
      const quoteOfStableId = quoteUri ? SearchDocIdStrategy.forRemoteAt(quoteUri) : undefined;
      const relations = replyToStableId || quoteOfStableId
        ? {
            ...(replyToStableId ? { replyToStableId } : {}),
            ...(quoteOfStableId ? { quoteOfStableId } : {}),
          }
        : undefined;

      const upsert: SearchPublicUpsertV1 = {
        stableDocId,
        upsertKind: 'full',
        canonicalContentId: canonicalRefId,
        protocolSource: 'at',
        sourceKind,
        at: {
          uri: atUri,
          cid: op.cid,
          did
        },
        author: {
          canonicalId: identity.canonicalId,
          apUri: identity.apUri,
          did,
          handle: identity.atHandle
        },
        content: {
          text: record.text || '',
          createdAt: record.createdAt || event.emittedAt || new Date().toISOString(),
          langs: record.langs,
          tags: tags.length > 0 ? tags : undefined,
          emojis: emojis.length > 0 ? emojis : undefined
        },
        relations,
        media: {
          hasMedia: mediaCount > 0,
          mediaCount
        },
        indexedAt: new Date().toISOString()
      };

      await this.eventPublisher.publish('search.public.upsert.v1', upsert as any);
    }
  }

  /**
   * Process a verified event from another Bluesky account (at.ingress.v1). Each one carries a
   * single record operation; identity and account events are not indexed.
   */
  async onAtIngressEvent(event: AtIngressEvent): Promise<void> {
    if (event.eventType !== '#commit' || !event.commit || !event.did) return;
    const { commit } = event;
    const commitEvent = {
      did: event.did,
      emittedAt: event.verifiedAt,
      ops: [{
        action: commit.operation,
        collection: commit.collection,
        rkey: commit.rkey,
        uri: `at://${event.did}/${commit.collection}/${commit.rkey}`,
        cid: commit.cid ?? undefined,
        record: commit.record ?? null,
      }],
    } as unknown as AtCommitV1;
    await this.onAtCommitEvent(commitEvent, 'remote');
  }
}

function localCanonicalRefId(op: AtCommitV1['ops'][number], record: any): string | undefined {
  if (typeof op.canonicalRefId === 'string' && op.canonicalRefId) return op.canonicalRefId;
  const bridged = record?._bridgeCanonicalRefId;
  return typeof bridged === 'string' && bridged ? bridged : undefined;
}

function extractQuotedAtUri(embed: any): string | undefined {
  if (!embed || typeof embed !== 'object') {
    return undefined;
  }

  if (embed.$type === 'app.bsky.embed.record' && typeof embed.record?.uri === 'string') {
    return embed.record.uri;
  }

  if (embed.$type === 'app.bsky.embed.recordWithMedia' && typeof embed.record?.uri === 'string') {
    return embed.record.uri;
  }

  return undefined;
}
