import type { CurrentUser, Env } from './types'
import { all, first, queryCount, run } from './db'
import { isAdmin } from './auth'
import { getSysConfig } from './config'
import { syncPostPoint } from './post'
import { sendTgMessage } from './telegram'
import {
  buildSiteLink,
  escapeHtml,
  getPage,
  getSize,
  getUserLevelByPoint,
  json,
  normalizeNullableString,
  nowIso,
  randomId,
  readBody,
  truncateText,
} from './utils'

const POST_COMMENT_PAGE_SIZE = 20
const MAX_WINNER_COUNT = 100

interface LotteryCandidate {
  cid: string
  floor: number
  page: number
  uid: string
  username: string
  avatarUrl: string | null
  headImg: string | null
  tgChatId: string | null
  content: string
}

export function extractPidFromInput(raw: unknown): string {
  const trimmed = String(raw || '').trim()
  if (!trimmed) {
    return ''
  }
  const match = trimmed.match(/\/post\/([^/?#]+)/)
  if (match?.[1]) {
    try {
      return decodeURIComponent(match[1]).trim()
    }
    catch {
      return match[1].trim()
    }
  }
  return trimmed
}

function secureRandomInt(maxExclusive: number): number {
  if (maxExclusive <= 1) {
    return 0
  }
  const maxUint32 = 0x100000000
  const limit = Math.floor(maxUint32 / maxExclusive) * maxExclusive
  const buf = new Uint32Array(1)
  while (true) {
    crypto.getRandomValues(buf)
    const value = buf[0]
    if (value < limit) {
      return value % maxExclusive
    }
  }
}

function pickRandomItems<T>(items: T[], count: number): T[] {
  const pool = [...items]
  const pickCount = Math.min(count, pool.length)
  for (let i = 0; i < pickCount; i++) {
    const j = i + secureRandomInt(pool.length - i)
    const tmp = pool[i]
    pool[i] = pool[j]
    pool[j] = tmp
  }
  return pool.slice(0, pickCount)
}

function buildCommentPath(pid: string, floor: number, page: number) {
  return page > 1 ? `/post/${pid}?page=${page}#${floor}` : `/post/${pid}#${floor}`
}

function canReadPost(currentUser: CurrentUser | null, post: { uid: string; read_role: number }) {
  if (currentUser?.role === 'ADMIN') {
    return true
  }
  if (currentUser?.uid === post.uid) {
    return true
  }
  const readRole = Number(post.read_role ?? 0)
  if (readRole <= 0) {
    return true
  }
  if (!currentUser) {
    return false
  }
  return getUserLevelByPoint(currentUser.point) >= readRole
}

async function collectLotteryCandidates(
  env: Env,
  post: { pid: string; uid: string },
  options: { excludeAuthor: boolean; excludePreviousWinners: boolean },
) {
  const commentRows = await all(env, `
    SELECT
      c.id,
      c.cid,
      c.uid,
      c.floor,
      c.content,
      c.created_at,
      u.username,
      u.avatar_url,
      u.head_img,
      u.status,
      u.tg_chat_id
    FROM comments c
    JOIN users u ON u.uid = c.uid
    WHERE c.pid = ?
    ORDER BY c.created_at ASC, c.id ASC
  `, [post.pid])

  const existingLotteries = await all(env, `
    SELECT lid, announcement_cid
    FROM lotteries
    WHERE pid = ?
  `, [post.pid])

  const announcementCids = new Set<string>(
    existingLotteries
      .map(row => String(row.announcement_cid || '').trim())
      .filter(Boolean),
  )

  const previousWinnerUids = new Set<string>()
  if (options.excludePreviousWinners && existingLotteries.length > 0) {
    const prevRows = await all(env, `
      SELECT DISTINCT uid
      FROM lottery_winners
      WHERE pid = ?
    `, [post.pid])
    for (const row of prevRows) {
      if (row.uid) {
        previousWinnerUids.add(String(row.uid))
      }
    }
  }

  const seenUids = new Set<string>()
  const excludedPreviousWinnerUsers = new Set<string>()
  const candidates: LotteryCandidate[] = []

  let duplicateCommentCount = 0
  let excludedAuthorComments = 0
  let excludedAnnouncementComments = 0
  let excludedBannedComments = 0

  for (let idx = 0; idx < commentRows.length; idx++) {
    const row = commentRows[idx]
    const cid = String(row.cid)
    const uid = String(row.uid)
    const page = Math.floor(idx / POST_COMMENT_PAGE_SIZE) + 1

    if (announcementCids.has(cid)) {
      excludedAnnouncementComments++
      continue
    }
    if (options.excludeAuthor && uid === post.uid) {
      excludedAuthorComments++
      continue
    }
    if (String(row.status || 'NORMAL') === 'BANNED') {
      excludedBannedComments++
      continue
    }
    if (options.excludePreviousWinners && previousWinnerUids.has(uid)) {
      excludedPreviousWinnerUsers.add(uid)
      continue
    }
    if (seenUids.has(uid)) {
      duplicateCommentCount++
      continue
    }

    seenUids.add(uid)
    candidates.push({
      cid,
      floor: Number(row.floor ?? idx + 1),
      page,
      uid,
      username: String(row.username || ''),
      avatarUrl: row.avatar_url ?? null,
      headImg: row.head_img ?? null,
      tgChatId: row.tg_chat_id ?? null,
      content: String(row.content || ''),
    })
  }

  return {
    totalComments: commentRows.length,
    candidates,
    duplicateCommentCount,
    excludedAuthorComments,
    excludedAnnouncementComments,
    excludedBannedComments,
    excludedPreviousWinnerCount: excludedPreviousWinnerUsers.size,
    previousLotteryCount: existingLotteries.length,
  }
}

export async function buildLotteryDTOs(env: Env, lotteryRows: any[]) {
  if (lotteryRows.length === 0) {
    return []
  }

  const lids = lotteryRows.map(row => String(row.lid))
  const placeholders = lids.map(() => '?').join(', ')
  const winnerRows = await all(env, `
    SELECT
      lw.lid,
      lw.pid,
      lw.cid,
      lw.floor,
      lw.uid,
      lw.username AS snapshot_username,
      lw.rank,
      u.username AS current_username,
      u.avatar_url,
      u.head_img,
      c.content AS comment_content,
      CASE
        WHEN c.id IS NOT NULL THEN (
          SELECT COUNT(*)
          FROM comments c2
          WHERE c2.pid = lw.pid
            AND (
              c2.created_at < c.created_at
              OR (c2.created_at = c.created_at AND c2.id < c.id)
            )
        )
        ELSE NULL
      END AS comment_position
    FROM lottery_winners lw
    LEFT JOIN users u ON u.uid = lw.uid
    LEFT JOIN comments c ON c.cid = lw.cid
    WHERE lw.lid IN (${placeholders})
    ORDER BY lw.rank ASC, lw.id ASC
  `, lids)

  const winnersByLid = new Map<string, any[]>()
  for (const row of winnerRows) {
    const lid = String(row.lid)
    const list = winnersByLid.get(lid) || []
    const floor = Number(row.floor ?? 1)
    const position = row.comment_position != null ? Number(row.comment_position) : Math.max(0, floor - 1)
    const page = Math.floor(position / POST_COMMENT_PAGE_SIZE) + 1
    const rawPreview = String(row.comment_content || '').replace(/\s+/g, ' ').trim()

    list.push({
      cid: String(row.cid),
      floor,
      page,
      rank: Number(row.rank ?? 1),
      uid: String(row.uid),
      username: String(row.current_username || row.snapshot_username || ''),
      avatarUrl: row.avatar_url ?? null,
      headImg: row.head_img ?? null,
      commentPreview: rawPreview ? truncateText(rawPreview, 80) : undefined,
    })
    winnersByLid.set(lid, list)
  }

  return lotteryRows.map(row => ({
    lid: String(row.lid),
    createdAt: row.created_at,
    pid: String(row.pid),
    postTitle: String(row.post_title || ''),
    title: String(row.title || ''),
    winnerCount: Number(row.winner_count ?? 0),
    actualWinnerCount: Number(row.actual_winner_count ?? 0),
    excludeAuthor: Number(row.exclude_author) === 1,
    dedupeByUser: Number(row.dedupe_by_user) === 1,
    excludePreviousWinners: Number(row.exclude_previous_winners) === 1,
    totalCommentCount: Number(row.total_comment_count ?? 0),
    participantCount: Number(row.participant_count ?? 0),
    announcementCid: row.announcement_cid ? String(row.announcement_cid) : null,
    note: row.note ? String(row.note) : null,
    operator: row.operator_uid
      ? {
          uid: String(row.operator_uid),
          username: String(row.operator_username || ''),
          avatarUrl: row.operator_avatar_url ?? null,
          headImg: row.operator_head_img ?? null,
          role: (row.operator_role || 'USER') as 'ADMIN' | 'USER',
        }
      : null,
    winners: winnersByLid.get(String(row.lid)) || [],
  }))
}

export async function getPostLotteries(env: Env, pid: string) {
  const rows = await all(env, `
    SELECT
      l.*,
      p.title AS post_title,
      u.username AS operator_username,
      u.avatar_url AS operator_avatar_url,
      u.head_img AS operator_head_img,
      u.role AS operator_role
    FROM lotteries l
    JOIN posts p ON p.pid = l.pid
    LEFT JOIN users u ON u.uid = l.operator_uid
    WHERE l.pid = ?
    ORDER BY l.created_at DESC, l.id DESC
  `, [pid])

  return buildLotteryDTOs(env, rows)
}

export async function handleLotteryPreview(request: Request, env: Env, currentUser: CurrentUser | null) {
  if (!currentUser) {
    return json({ success: false, message: '请先去登录' })
  }
  if (currentUser.status === 'BANNED') {
    return json({ success: false, message: '用户已被封禁，无法操作' })
  }

  const body = await readBody(request)
  const pid = extractPidFromInput(body.pid)
  if (!pid) {
    return json({ success: false, message: '请指定帖子 ID 或帖子链接' })
  }

  const post = await first(env, `
    SELECT p.pid, p.uid, p.title, p.reply_count, u.username AS author_username
    FROM posts p
    JOIN users u ON u.uid = p.uid
    WHERE p.pid = ?
  `, [pid])

  if (!post) {
    return json({ success: false, message: '指定的帖子不存在' })
  }
  if (!isAdmin(currentUser) && currentUser.uid !== post.uid) {
    return json({ success: false, message: '只有管理员或帖子作者才能发起抽奖' })
  }

  const excludeAuthor = body.excludeAuthor !== undefined ? Boolean(body.excludeAuthor) : true
  const excludePreviousWinners = Boolean(body.excludePreviousWinners)

  const stats = await collectLotteryCandidates(env, { pid: String(post.pid), uid: String(post.uid) }, {
    excludeAuthor,
    excludePreviousWinners,
  })

  return json({
    success: true,
    preview: {
      post: {
        pid: String(post.pid),
        title: String(post.title),
        authorUid: String(post.uid),
        authorUsername: String(post.author_username || ''),
        replyCount: Number(post.reply_count ?? 0),
      },
      totalComments: stats.totalComments,
      uniqueParticipants: stats.candidates.length,
      duplicateCommentCount: stats.duplicateCommentCount,
      excludedAuthorComments: stats.excludedAuthorComments,
      excludedAnnouncementComments: stats.excludedAnnouncementComments,
      excludedBannedComments: stats.excludedBannedComments,
      excludedPreviousWinnerCount: stats.excludedPreviousWinnerCount,
      previousLotteryCount: stats.previousLotteryCount,
    },
  })
}

export async function handleLotteryDraw(request: Request, env: Env, currentUser: CurrentUser | null) {
  if (!currentUser) {
    return json({ success: false, message: '请先去登录' })
  }
  if (currentUser.status === 'BANNED') {
    return json({ success: false, message: '用户已被封禁，无法操作' })
  }

  const body = await readBody(request)
  const pid = extractPidFromInput(body.pid)
  if (!pid) {
    return json({ success: false, message: '请指定帖子 ID 或帖子链接' })
  }

  const title = String(body.title || '帖子评论抽奖').trim()
  if (!title) {
    return json({ success: false, message: '请填写抽奖标题或奖品名称' })
  }
  if (title.length > 80) {
    return json({ success: false, message: '抽奖标题不能超过 80 个字符' })
  }

  const winnerCount = Number(body.winnerCount)
  if (!Number.isInteger(winnerCount) || winnerCount < 1 || winnerCount > MAX_WINNER_COUNT) {
    return json({ success: false, message: `中奖人数必须为 1 到 ${MAX_WINNER_COUNT} 之间的整数` })
  }

  const excludeAuthor = body.excludeAuthor !== undefined ? Boolean(body.excludeAuthor) : true
  const excludePreviousWinners = Boolean(body.excludePreviousWinners)
  const publishComment = body.publishComment !== undefined ? Boolean(body.publishComment) : true
  const note = normalizeNullableString(body.note)
  if (note && note.length > 300) {
    return json({ success: false, message: '备注说明不能超过 300 个字符' })
  }

  const post = await first(env, `
    SELECT p.pid, p.uid, p.title
    FROM posts p
    WHERE p.pid = ?
  `, [pid])

  if (!post) {
    return json({ success: false, message: '指定的帖子不存在' })
  }
  if (!isAdmin(currentUser) && currentUser.uid !== post.uid) {
    return json({ success: false, message: '只有管理员或帖子作者才能发起抽奖' })
  }

  const stats = await collectLotteryCandidates(env, { pid: String(post.pid), uid: String(post.uid) }, {
    excludeAuthor,
    excludePreviousWinners,
  })

  if (stats.candidates.length === 0) {
    return json({ success: false, message: '该帖子暂无可参与抽奖的有效评论' })
  }
  if (winnerCount > stats.candidates.length) {
    return json({
      success: false,
      message: `有效参与人数不足（评论去重后仅 ${stats.candidates.length} 人，无法抽取 ${winnerCount} 人）`,
    })
  }

  const winners = pickRandomItems(stats.candidates, winnerCount)
  const lid = randomId('l')
  const now = nowIso()

  let announcementCid: string | null = null
  if (publishComment) {
    const maxFloor = await first(env, 'SELECT MAX(floor) AS floor FROM comments WHERE pid = ?', [pid])
    announcementCid = randomId('c')
    const rules = ['评论去重']
    if (excludeAuthor) {
      rules.push('排除楼主')
    }
    if (excludePreviousWinners) {
      rules.push('排除历史中奖用户')
    }

    const winnerLines = winners.map((winner, index) => {
      const floorLink = buildCommentPath(pid, winner.floor, winner.page)
      return `${index + 1}. [#${winner.floor}楼](${floorLink}) [@${winner.username}](/member/${encodeURIComponent(winner.username)})`
    })

    const commentLines = [
      `🎉 **抽奖开奖公示：${title}**`,
      '',
      `- 参与统计：共 ${stats.totalComments} 条评论，去重后有效参与 **${stats.candidates.length}** 人`,
      `- 抽奖规则：${rules.join('、')}，共抽取 **${winners.length}** 人`,
      '- 中奖名单：',
      ...winnerLines,
    ]
    if (note) {
      commentLines.push('', `> 说明：${note}`)
    }

    const announcementContent = commentLines.join('\n')
    await run(env, `
      INSERT INTO comments (cid, created_at, updated_at, uid, pid, mentioned, content, floor)
      VALUES (?, ?, ?, ?, ?, '[]', ?, ?)
    `, [announcementCid, now, now, currentUser.uid, pid, announcementContent, Number(maxFloor?.floor ?? 0) + 1])

    await run(env, `
      UPDATE users
      SET comment_count = comment_count + 1, last_active = ?, updated_at = ?
      WHERE uid = ?
    `, [now, now, currentUser.uid])

    await run(env, `
      UPDATE posts
      SET reply_count = reply_count + 1, last_comment_time = ?, last_comment_uid = ?, updated_at = ?
      WHERE pid = ?
    `, [now, currentUser.uid, now, pid])

    await syncPostPoint(env, pid)
  }

  await run(env, `
    INSERT INTO lotteries (
      lid, created_at, pid, operator_uid, title,
      winner_count, actual_winner_count,
      exclude_author, dedupe_by_user, exclude_previous_winners,
      total_comment_count, participant_count,
      announcement_cid, note
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)
  `, [
    lid,
    now,
    pid,
    currentUser.uid,
    title,
    winnerCount,
    winners.length,
    excludeAuthor ? 1 : 0,
    excludePreviousWinners ? 1 : 0,
    stats.totalComments,
    stats.candidates.length,
    announcementCid,
    note,
  ])

  const config = await getSysConfig(env)
  const postTitleText = String(post.title || '')
  const escapedPostTitle = escapeHtml(postTitleText)
  const escapedLotteryTitle = escapeHtml(title)
  const escapedNote = note ? escapeHtml(note) : ''

  const tgTasks: Promise<unknown>[] = []
  for (let i = 0; i < winners.length; i++) {
    const winner = winners[i]
    const rank = i + 1
    await run(env, `
      INSERT INTO lottery_winners (created_at, lid, pid, cid, floor, uid, username, rank)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `, [now, lid, pid, winner.cid, winner.floor, winner.uid, winner.username, rank])

    const floorPath = buildCommentPath(pid, winner.floor, winner.page)
    const msgContent = `恭喜你在帖子<a class="mx-1 text-blue-500" href='${floorPath}'>${escapedPostTitle}</a>的抽奖「${escapedLotteryTitle}」中奖（中奖楼层：#${winner.floor}）！${escapedNote ? ` 备注：${escapedNote}` : ''}`
    await run(env, `
      INSERT INTO messages (created_at, updated_at, read, from_uid, to_uid, content, type, relation_id)
      VALUES (?, ?, 0, ?, ?, ?, 'LOTTERY_WIN', ?)
    `, [now, now, currentUser.uid, winner.uid, msgContent, pid])

    if (winner.tgChatId) {
      const fullLink = buildSiteLink(config, floorPath)
      const tgText = [
        `🎉 恭喜中奖！`,
        `你在帖子《${postTitleText}》的抽奖「${title}」中奖了！`,
        `中奖楼层：#${winner.floor}`,
        note ? `说明：${note}` : '',
        fullLink,
      ].filter(Boolean).join('\n')
      tgTasks.push(sendTgMessage(config, winner.tgChatId, tgText))
    }
  }

  if (tgTasks.length > 0) {
    await Promise.allSettled(tgTasks)
  }

  const createdRow = await first(env, `
    SELECT
      l.*,
      p.title AS post_title,
      u.username AS operator_username,
      u.avatar_url AS operator_avatar_url,
      u.head_img AS operator_head_img,
      u.role AS operator_role
    FROM lotteries l
    JOIN posts p ON p.pid = l.pid
    LEFT JOIN users u ON u.uid = l.operator_uid
    WHERE l.lid = ?
  `, [lid])

  const [lottery] = createdRow ? await buildLotteryDTOs(env, [createdRow]) : [null]

  return json({
    success: true,
    message: `开奖成功！已抽取 ${winners.length} 位中奖用户并发送通知`,
    lottery,
  })
}

export async function handleLotteryList(request: Request, env: Env, currentUser: CurrentUser | null, url: URL) {
  const body = request.method.toUpperCase() === 'POST' ? await readBody(request) : {}
  const pid = extractPidFromInput(body.pid ?? url.searchParams.get('pid') ?? '')
  const page = getPage(body.page ?? url.searchParams.get('page'))
  const size = getSize(body.size ?? url.searchParams.get('size'), 20)

  if (pid) {
    const post = await first(env, 'SELECT pid, uid, read_role FROM posts WHERE pid = ?', [pid])
    if (!post) {
      return json({ success: false, message: '帖子不存在', lotteries: [], total: 0 })
    }
    if (!canReadPost(currentUser, { uid: String(post.uid), read_role: Number(post.read_role ?? 0) })) {
      return json({ success: false, message: '无权查看该帖子的抽奖公示', lotteries: [], total: 0 })
    }

    const rows = await all(env, `
      SELECT
        l.*,
        p.title AS post_title,
        u.username AS operator_username,
        u.avatar_url AS operator_avatar_url,
        u.head_img AS operator_head_img,
        u.role AS operator_role
      FROM lotteries l
      JOIN posts p ON p.pid = l.pid
      LEFT JOIN users u ON u.uid = l.operator_uid
      WHERE l.pid = ?
      ORDER BY l.created_at DESC, l.id DESC
      LIMIT ? OFFSET ?
    `, [pid, size, (page - 1) * size])
    const total = await queryCount(env, 'SELECT COUNT(*) AS count FROM lotteries WHERE pid = ?', [pid])

    return json({
      success: true,
      lotteries: await buildLotteryDTOs(env, rows),
      total,
    })
  }

  const filters: string[] = []
  const args: any[] = []
  if (!isAdmin(currentUser)) {
    filters.push('p.read_role != 999')
    if (currentUser) {
      const level = getUserLevelByPoint(currentUser.point)
      filters.push('(p.read_role <= ? OR p.uid = ?)')
      args.push(level, currentUser.uid)
    }
    else {
      filters.push('p.read_role <= 0')
    }
  }

  const whereClause = filters.length ? `WHERE ${filters.join(' AND ')}` : ''
  const rows = await all(env, `
    SELECT
      l.*,
      p.title AS post_title,
      u.username AS operator_username,
      u.avatar_url AS operator_avatar_url,
      u.head_img AS operator_head_img,
      u.role AS operator_role
    FROM lotteries l
    JOIN posts p ON p.pid = l.pid
    LEFT JOIN users u ON u.uid = l.operator_uid
    ${whereClause}
    ORDER BY l.created_at DESC, l.id DESC
    LIMIT ? OFFSET ?
  `, [...args, size, (page - 1) * size])

  const total = await queryCount(env, `
    SELECT COUNT(*) AS count
    FROM lotteries l
    JOIN posts p ON p.pid = l.pid
    ${whereClause}
  `, args)

  return json({
    success: true,
    lotteries: await buildLotteryDTOs(env, rows),
    total,
  })
}

export async function handleManageLotteryDelete(request: Request, env: Env, currentUser: CurrentUser | null, url: URL) {
  if (!isAdmin(currentUser)) {
    return json({ success: false, message: '只有管理员才能访问' })
  }

  const body = await readBody(request)
  const lid = String(body.lid || url.searchParams.get('lid') || '').trim()
  if (!lid) {
    return json({ success: false, message: '缺少抽奖记录 ID' })
  }

  const existing = await first(env, 'SELECT lid FROM lotteries WHERE lid = ?', [lid])
  if (!existing) {
    return json({ success: false, message: '抽奖记录不存在' })
  }

  await run(env, 'DELETE FROM lottery_winners WHERE lid = ?', [lid])
  await run(env, 'DELETE FROM lotteries WHERE lid = ?', [lid])

  return json({ success: true, message: '已删除该抽奖记录' })
}
