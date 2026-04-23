import type { Job } from 'bullmq';
import type { PoolConnection, RowDataPacket } from 'mysql2/promise';
import axios from 'axios';
import https from 'https';
import type { MaybeDocument } from 'nano';
import type { JobPayload } from '../config/queues';
import type { InterfaceConfig } from '../db/couchdb';
import { useDb } from '../db/couchdb';
import { getPool, query } from '../db/mysql';
import env from '../config/env';

// ═══════════════════════════════════════════════════════════════════════════════
// Public result type
// ═══════════════════════════════════════════════════════════════════════════════

export interface BDNInboundResult {
  processed: number;
  errors: number;
}

// ═══════════════════════════════════════════════════════════════════════════════
// MySQL row types
// ═══════════════════════════════════════════════════════════════════════════════

interface PkbRow extends RowDataPacket {
  iPKBRecId: number;
  szPKBDocNum: string;
  iServingOrgID: number;
  iAssetID: number;
  iNotifType: number;
  szRemark: string;
  iStatus: number;
  szCreatedBy: string;
  dtmCreatedDate: Date;
  tCreatedDate: string;
}

interface PkbDetailRow extends RowDataPacket {
  iPKBRecId: number;
  iCatalogDamage: number;
  iCatalogCause: number;
  decQty: number;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Internal data shapes
// ═══════════════════════════════════════════════════════════════════════════════

interface EnrichedItem extends PkbRow {
  szCorpEquipmentNo: string | null;
  szNotifTypeCode: string | null;
  userFullName: string | null;
}

interface HierarchyNode {
  id: number;
  name: string;
  children?: HierarchyNode[];
}

interface SapHeaderItem {
  sPKBNumber: string;
  sCorpEquipmentNo: string | null;
  sNotifType: string | null;
  dCreateDate: string;
  dCreateTime: string;
  sNotifDesc: string;
  sReportedBy: string;
}

interface SapDetailItem {
  sPKBNumber: string;
  sCatDamaged: string | null;
  sCatCause: string | null;
  decQty: number;
}

interface SapPayload {
  sRequestBy: string;
  sRequestNumber: string;
  sUnitNm: string;
  iTotal: number;
  arHeader: SapHeaderItem[];
  arItem: SapDetailItem[];
}

interface SapResponse {
  code: number;
  sMsgText?: string;
}

// ═══════════════════════════════════════════════════════════════════════════════
// CouchDB view helpers
// ═══════════════════════════════════════════════════════════════════════════════

/** Returns the `value` of the first row from a CouchDB view, or null. */
async function viewFirst<T = unknown>(
  dbName: string,
  design: string,
  view: string,
  params: Record<string, unknown>
): Promise<T | null> {
  try {
    const db = useDb<MaybeDocument>(dbName);
    const res = await (db as any).view(design, view, params);
    return res.rows?.length ? (res.rows[0].value as T) : null;
  } catch (err) {
    console.error(`[BDN_INBOUND] view error ${dbName}/${design}/${view}:`, (err as Error).message);
    return null;
  }
}

/** Queries a CouchDB master-data view and extracts a single string field. */
async function getMasterValue(
  dbName: string,
  design: string,
  view: string,
  key: unknown,
  valueKey: string
): Promise<string | null> {
  const val = await viewFirst<Record<string, unknown>>(dbName, design, view, { key, limit: 1 });
  return val?.[valueKey] != null ? String(val[valueKey]) : null;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Hierarchy tree helper
// ═══════════════════════════════════════════════════════════════════════════════

function findOrgById(nodes: HierarchyNode[], targetId: number): HierarchyNode | null {
  for (const node of nodes) {
    if (node.id === targetId) return node;
    if (node.children) {
      const found = findOrgById(node.children, targetId);
      if (found) return found;
    }
  }
  return null;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Request number generation
// ═══════════════════════════════════════════════════════════════════════════════

/**
 * Generates or increments the daily BDN request number stored in CouchDB.
 * Format: BDN{YYYYMMDD}{0000001} (18 chars, 7-digit sequence).
 */
async function generateRequestNumber(keyDate: string): Promise<string> {
  const now = new Date();
  const datePrefix = `${now.getFullYear()}${String(now.getMonth() + 1).padStart(2, '0')}${String(now.getDate()).padStart(2, '0')}`;
  const db = useDb<MaybeDocument>(env.couchdb.appTransactionsDb);

  let requestNumber: string;

  try {
    const res = await (db as any).view('logs', 'request-number-object', {
      key: [keyDate, 'BDN'],
      limit: 1,
    });

    if (res.rows?.length > 0) {
      // Increment existing sequence
      const doc = res.rows[0].value as Record<string, any>;
      const prev: string = doc.data.lastRequestNumber;
      const seqPart = prev.substring(11); // BDN(3) + YYYYMMDD(8) = 11
      const nextSeq = parseInt(seqPart, 10) + 1;
      const formatted = String(nextSeq).padStart(seqPart.length, '0');
      requestNumber = `BDN${datePrefix}${formatted}`;
      doc.data.lastRequestNumber = requestNumber;
      await db.insert(doc as any).catch((e: Error) =>
        console.warn('[BDN_INBOUND] Request number update failed:', e.message)
      );
    } else {
      // First request of the day
      requestNumber = `BDN${datePrefix}0000001`;
      await db.insert({
        logType: 'log-request-number',
        topic: 'plant-maintenance',
        environment: env.mode,
        apps: 'dotms',
        data: { lastRequestNumber: requestNumber, date: keyDate, object: 'BDN' },
      } as any).catch((e: Error) =>
        console.warn('[BDN_INBOUND] Request number create failed:', e.message)
      );
    }
  } catch (err) {
    // Fallback: generate without persisting — still unique enough for one run
    console.error('[BDN_INBOUND] generateRequestNumber error:', (err as Error).message);
    requestNumber = `BDN${datePrefix}0000001`;
  }

  return requestNumber;
}

// ═══════════════════════════════════════════════════════════════════════════════
// Main processor
// ═══════════════════════════════════════════════════════════════════════════════

export async function processBdnInbound(job: Job<JobPayload>): Promise<BDNInboundResult> {
  const { triggeredBy, interfaceConfig } = job.data;
  const cfg = interfaceConfig as InterfaceConfig | undefined;

  if (!cfg) throw new Error('[BDN_INBOUND] interfaceConfig missing from job payload');

  console.log(`[BDN_INBOUND] job#${job.id} trigger=${triggeredBy} endpoint=${cfg.endPoint}`);

  // Date helpers
  const now = new Date();
  const pad = (n: number, w = 2) => String(n).padStart(w, '0');
  const keyDate = `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())}`;

  // ── 1. Fetch pending PKB records ─────────────────────────────────────────

  const pkbList = await query<PkbRow[]>(
    `SELECT
       pkb.iPKBRecId,
       pkb.szPKBDocNum,
       pkb.iServingOrgID,
       pkb.iAssetID,
       pkb.iNotifType,
       pkb.szRemark,
       pkb.iStatus,
       pkb.szCreatedBy,
       pkb.dtmCreatedDate,
       TIME(pkb.dtmCreatedDate) AS tCreatedDate
     FROM pm_pkb pkb
     JOIN pm_d1pkb d1pkb ON pkb.iPKBRecId = d1pkb.iPKBRecId
     WHERE pkb.iStatus != 2
       AND (pkb.iStatusInbound = 0 OR pkb.iStatusInbound IS NULL)
       AND (pkb.szNotificationID IS NULL OR pkb.szNotificationID = '')
       AND DATE(pkb.dtDocPKB) >= DATE_SUB(CURDATE(), INTERVAL 30 DAY)
       AND pkb.iPKBRecId       IS NOT NULL
       AND pkb.szPKBDocNum     IS NOT NULL
       AND pkb.iServingOrgID   IS NOT NULL
       AND pkb.iAssetID        IS NOT NULL
       AND pkb.dtDocPKB        IS NOT NULL
       AND pkb.iNotifType      IS NOT NULL
       AND pkb.szRemark        IS NOT NULL
       AND pkb.iStatus         IS NOT NULL
       AND pkb.szCreatedBy     IS NOT NULL
       AND pkb.dtmCreatedDate  IS NOT NULL
     GROUP BY pkb.iPKBRecId`
  );

  if (!pkbList.length) {
    console.log('[BDN_INBOUND] No pending PKB records found');
    return { processed: 0, errors: 0 };
  }

  // ── 2. Group by organization ─────────────────────────────────────────────

  const orgMap = new Map<number, PkbRow[]>();
  for (const row of pkbList) {
    if (!orgMap.has(row.iServingOrgID)) orgMap.set(row.iServingOrgID, []);
    orgMap.get(row.iServingOrgID)!.push(row);
  }

  // ── 3. Fetch hierarchy tree once ─────────────────────────────────────────

  const hierarchyVal = await viewFirst<{ data: HierarchyNode[] }>(
    env.couchdb.libsDb, 'hierarchy', 'code', { key: 'DIG01-AREA-01' }
  );
  const hierarchyTree: HierarchyNode[] = hierarchyVal?.data ?? [];

  // ── 4. Create initial integration + summary logs ─────────────────────────

  const logsDb = useDb<MaybeDocument>(env.couchdb.appLogsDb);

  let integrationLogId = '';
  let summaryLogId = '';

  try {
    const iRes = await logsDb.insert({
      type: 'cronjob-integration',
      topic: 'plant-maintenance',
      environment: env.mode,
      apps: 'dotms',
      data: {
        cronConfig: cfg.code,
        url: cfg.endPoint,
        requestedAt: new Date().toISOString(),
        responsedAt: '',
        statusCode: '',
        totalData: 0,
      },
      createdAt: new Date().toISOString(),
      createdBy: 'system',
    } as any);
    integrationLogId = iRes.id;

    const sRes = await logsDb.insert({
      type: 'cronjob-summary',
      topic: 'plant-maintenance',
      environment: env.mode,
      apps: 'dotms',
      source: { party: 'sap-pi' },
      data: {
        interfaceType: 'Inbound',
        interfaceName: 'BDN',
        totalRID: orgMap.size,
        totalData: 0,
        errorRID: 0,
        errorData: 0,
        detail: [],
      },
      createdAt: new Date().toISOString(),
      createdBy: 'system',
    } as any);
    summaryLogId = sRes.id;
  } catch (err) {
    console.error('[BDN_INBOUND] Failed to create initial logs:', (err as Error).message);
  }

  // ── 5. Process each organization group sequentially ──────────────────────

  const httpsAgent = new https.Agent({ rejectUnauthorized: false });
  let processed = 0;
  let errors = 0;

  for (const [orgId, rawItems] of orgMap) {
    try {
      const orgName = findOrgById(hierarchyTree, orgId)?.name ?? String(orgId);

      // -- Enrich all items in parallel (asset, notif type, user lookup) --
      const enrichedItems: EnrichedItem[] = await Promise.all(
        rawItems.map(async (item) => {
          const [szCorpEquipmentNo, szNotifTypeCode, userFullName] = await Promise.all([
            getMasterValue(env.couchdb.assetDb, 'truck', 'by-assetID', item.iAssetID, 'szCorpEquipmentNo'),
            getMasterValue(env.couchdb.masterDb, 'valueref', 'reference-by-topic-id', ['notification-type', String(item.iNotifType)], 'code'),
            getMasterValue(env.couchdb.usersDb, 'view-user', 'by-id', item.szCreatedBy, 'fullName'),
          ]);
          return { ...item, szCorpEquipmentNo, szNotifTypeCode, userFullName };
        })
      );

      // -- Generate request number --
      const requestNumber = await generateRequestNumber(keyDate);

      // -- Batch-fetch all PKB details for this org group in one query --
      const pkbIds = enrichedItems.map(i => i.iPKBRecId);
      const detailPlaceholders = pkbIds.map(() => '?').join(',');
      const allDetails = await query<PkbDetailRow[]>(
        `SELECT iPKBRecId, iCatalogDamage, iCatalogCause, decQty
         FROM pm_d1pkb
         WHERE iPKBRecId IN (${detailPlaceholders})
           AND iCatalogDamage IS NOT NULL
           AND iCatalogCause  IS NOT NULL`,
        pkbIds
      );

      // Group details by iPKBRecId
      const detailMap = new Map<number, PkbDetailRow[]>();
      for (const d of allDetails) {
        if (!detailMap.has(d.iPKBRecId)) detailMap.set(d.iPKBRecId, []);
        detailMap.get(d.iPKBRecId)!.push(d);
      }

      // -- Build SAP headers + detail items --
      const arHeader: SapHeaderItem[] = [];
      const arItem: SapDetailItem[] = [];

      for (const item of enrichedItems) {
        const created = item.dtmCreatedDate instanceof Date
          ? item.dtmCreatedDate
          : new Date(item.dtmCreatedDate);
        const dCreateDate = `${created.getFullYear()}-${pad(created.getMonth() + 1)}-${pad(created.getDate())}`;

        arHeader.push({
          sPKBNumber:      item.szPKBDocNum,
          sCorpEquipmentNo: item.szCorpEquipmentNo,
          sNotifType:      item.szNotifTypeCode,
          dCreateDate,
          dCreateTime:     item.tCreatedDate,
          sNotifDesc:      item.szRemark,
          sReportedBy:     item.userFullName ? item.userFullName.slice(0, 12) : 'System',
        });

        const itemDetails = detailMap.get(item.iPKBRecId) ?? [];
        for (const detail of itemDetails) {
          // Resolve catalog codes in parallel
          const [sCatDamaged, sCatCause] = await Promise.all([
            getMasterValue(env.couchdb.masterDb, 'valueref', 'reference-by-topic-id', ['catalog-damage', String(detail.iCatalogDamage)], 'code'),
            getMasterValue(env.couchdb.masterDb, 'valueref', 'reference-by-topic-id', ['catalog-cause',  String(detail.iCatalogCause)],  'code'),
          ]);
          arItem.push({ sPKBNumber: item.szPKBDocNum, sCatDamaged, sCatCause, decQty: detail.decQty });
        }
      }

      const payload: SapPayload = {
        sRequestBy:    'SMARTPLATFROM-ADMIN',
        sRequestNumber: requestNumber,
        sUnitNm:        orgName,
        iTotal:         enrichedItems.length,
        arHeader,
        arItem,
      };

      // -- Validate payload before sending --
      if (payload.iTotal !== payload.arHeader.length) {
        console.warn(`[BDN_INBOUND] Org ${orgId}: iTotal/arHeader mismatch — skipping`);
        errors++;
        continue;
      }
      if (Object.values(payload).some(v => v === undefined || v === null)) {
        console.warn(`[BDN_INBOUND] Org ${orgId}: null header field — skipping`);
        errors++;
        continue;
      }
      if (arItem.some(obj => Object.values(obj).some(v => v === undefined || v === null))) {
        console.warn(`[BDN_INBOUND] Org ${orgId}: null arItem field — skipping`);
        errors++;
        continue;
      }

      // -- Save request to bucket (get document ID for pm_interfacelog) --
      const bucketDb = useDb<MaybeDocument>(env.couchdb.appBucketDb);
      let bucketId = '';
      try {
        const bRes = await bucketDb.insert({
          type: 'cron-pulling-preparation',
          topic: 'plant-maintenance',
          environment: env.mode,
          destination: { party: 'sap-pi', url: cfg.endPoint },
          payloadSize: JSON.stringify(payload).length,
          payload,
          createdAt: new Date().toISOString(),
          createdBy: 'system',
        } as any);
        bucketId = bRes.id;
      } catch (err) {
        console.error('[BDN_INBOUND] Bucket insert failed:', (err as Error).message);
      }

      // -- POST to SAP PI --
      const authHeader = Buffer.from(`${cfg.credentials.username}:${cfg.credentials.password}`).toString('base64');
      let sapResponse: SapResponse = { code: 0, sMsgText: '' };
      let isSuccess = false;

      try {
        const resp = await axios.post<SapResponse>(cfg.endPoint, payload, {
          headers: {
            Authorization: `Basic ${authHeader}`,
            'Content-Type': 'application/json; charset=utf-8',
          },
          httpsAgent,
          timeout: 30_000,
        });
        sapResponse = resp.data;
        isSuccess = sapResponse.code >= 200 && sapResponse.code < 300;
      } catch (err) {
        const axErr = err as { response?: { status: number; data: unknown }; message: string };
        console.error(`[BDN_INBOUND] SAP POST failed for org ${orgId}:`, axErr.message);
        if (axErr.response) {
          sapResponse = { code: axErr.response.status, sMsgText: String(axErr.response.data) };
        } else {
          errors++;
          continue;
        }
      }

      // -- Update MySQL: pm_pkb status + pm_interfacelog (single transaction) --
      const conn: PoolConnection = await getPool().getConnection();
      try {
        await conn.beginTransaction();

        // Update pm_pkb status on success
        if (isSuccess && pkbIds.length) {
          const nowMs = new Date();
          const formattedNow = `${nowMs.getFullYear()}-${pad(nowMs.getMonth()+1)}-${pad(nowMs.getDate())} ${pad(nowMs.getHours())}:${pad(nowMs.getMinutes())}:${pad(nowMs.getSeconds())}.${String(nowMs.getMilliseconds()).padStart(3,'0')}`;
          await conn.execute(
            `UPDATE pm_pkb
             SET iStatusInbound = 2, iRequestNumber = ?, szModifiedBy = 'system', dtmModifiedDate = ?
             WHERE iPKBRecId IN (${pkbIds.map(() => '?').join(',')})`,
            [requestNumber, formattedNow, ...pkbIds]
          );
        }

        // Delete old interface logs for these PKB numbers, then re-insert
        const pkbNumbers = arHeader.map(h => h.sPKBNumber);
        if (pkbNumbers.length) {
          await conn.execute(
            `DELETE FROM pm_interfacelog
             WHERE szDataNumber IN (${pkbNumbers.map(() => '?').join(',')}) AND sTypeInterface = 'BDN'`,
            pkbNumbers
          );

          const nowLog = new Date();
          const processDate = `${nowLog.getFullYear()}-${pad(nowLog.getMonth()+1)}-${pad(nowLog.getDate())}`;
          const processTime = `${pad(nowLog.getHours())}:${pad(nowLog.getMinutes())}:${pad(nowLog.getSeconds())}`;
          const statusStr = isSuccess ? 'Success' : 'Error';

          // Build pkb map from in-memory enriched items to avoid an extra SELECT
          const pkbDocMap = new Map(enrichedItems.map(i => [i.szPKBDocNum, i]));

          const insertValues = arHeader.map(h => {
            const pkbItem = pkbDocMap.get(h.sPKBNumber);
            return [
              bucketId,
              'BDN',
              orgName,
              requestNumber,
              processDate,
              processTime,
              pkbItem?.iPKBRecId   ?? null,
              h.sPKBNumber,
              pkbItem?.dtmCreatedDate ?? null,
              statusStr,
              sapResponse.sMsgText ?? '',
              'Finish Inbound',
              integrationLogId,
              summaryLogId,
            ];
          });

          await conn.execute(
            `INSERT INTO pm_interfacelog
             (document_id, sTypeInterface, sUnitNm, sRequestNumber, dProcessDate, tProcessTime,
              IdData, szDataNumber, dtmCreateDate, sStatus, sMsgText, szRemark, integration_id, summary_id)
             VALUES ${insertValues.map(() => '(?,?,?,?,?,?,?,?,?,?,?,?,?,?)').join(',')}`,
            insertValues.flat()
          );
        }

        await conn.commit();
      } catch (err) {
        await conn.rollback();
        console.error(`[BDN_INBOUND] MySQL update failed for org ${orgId}:`, (err as Error).message);
        errors++;
      } finally {
        conn.release();
      }

      // -- Update CouchDB integration + summary logs --
      try {
        const integRes = await (logsDb as any).view('cronjob', 'integration', {
          key: integrationLogId,
          include_docs: true,
        });
        const integDoc = integRes.rows?.[0]?.doc as Record<string, any> | undefined;
        if (integDoc) {
          integDoc.data.responsedAt = new Date().toISOString();
          integDoc.data.totalData  += payload.iTotal;
          integDoc.data.statusCode  = sapResponse.code;
          await logsDb.insert(integDoc as any).catch(() => {});
        }

        const summaryRes = await (logsDb as any).view('cronjob', 'summary', {
          key: summaryLogId,
          include_docs: true,
        });
        const summaryDoc = summaryRes.rows?.[0]?.doc as Record<string, any> | undefined;
        if (summaryDoc) {
          summaryDoc.data.totalData += payload.iTotal;
          if (!isSuccess) {
            summaryDoc.data.errorRID  += 1;
            summaryDoc.data.errorData += payload.iTotal;
          }
          summaryDoc.data.detail.push({
            requestNumber,
            status:           isSuccess ? 'Success' : 'Error',
            messageText:      sapResponse.sMsgText ?? '',
            organizationName: orgName,
            totalData:        payload.iTotal,
            errorData:        isSuccess ? 0 : payload.iTotal,
          });
          await logsDb.insert(summaryDoc as any).catch(() => {});
        }

        // Write temporary transaction record
        const txnDb = useDb<MaybeDocument>(env.couchdb.appTransactionsDb);
        await txnDb.insert({
          logType: 'log-temporary',
          topic: 'plant-maintenance',
          environment: env.mode,
          apps: 'dotms',
          data: {
            requestNumber,
            interfaceType:    'BDN',
            organizationName: orgName,
            total:            payload.iTotal,
          },
          createdAt: new Date().toISOString(),
          createdBy: 'system',
        } as any).catch(() => {});
      } catch (err) {
        console.error('[BDN_INBOUND] CouchDB log update failed:', (err as Error).message);
      }

      if (isSuccess) processed += payload.iTotal;
      else errors += payload.iTotal;

    } catch (err) {
      console.error(`[BDN_INBOUND] Unexpected error for org ${orgId}:`, (err as Error).message);
      errors++;
    }
  }

  console.log(`[BDN_INBOUND] Completed — processed=${processed} errors=${errors}`);
  return { processed, errors };
}
