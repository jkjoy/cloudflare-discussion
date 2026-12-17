import type { CurrentUser } from './types'
import { json, readBody } from './utils'
import { extractB23ShortUrl, parseBilibiliInput } from '../../utils/bilibili'

const ALLOWED_BILIBILI_HOSTS = new Set([
  'b23.tv',
  'www.b23.tv',
  'bili2233.cn',
  'www.bili2233.cn',
  'bilibili.com',
  'www.bilibili.com',
  'm.bilibili.com',
  'player.bilibili.com',
])

function isAllowedBilibiliUrl(rawUrl: string): URL | null {
  try {
    const parsed = new URL(rawUrl)
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return null
    }
    const hostname = parsed.hostname.toLowerCase()
    if (!ALLOWED_BILIBILI_HOSTS.has(hostname) && !hostname.endsWith('.bilibili.com')) {
      return null
    }
    return parsed
  }
  catch {
    return null
  }
}

export async function handleBilibiliResolve(request: Request, currentUser: CurrentUser | null) {
  if (!currentUser) {
    return json({ success: false, message: '请先去登录' })
  }

  const body = await readBody(request)
  const rawInput = String(body.url || '').trim()
  if (!rawInput) {
    return json({ success: false, message: '请输入 Bilibili 视频地址' })
  }

  const direct = parseBilibiliInput(rawInput)
  if (direct) {
    return json({ success: true, ...direct })
  }

  const shortUrl = extractB23ShortUrl(rawInput)
  if (!shortUrl) {
    return json({ success: false, message: '无法识别该 Bilibili 视频链接，请输入正确的视频地址或 BV 号' })
  }

  let currentUrl = shortUrl
  for (let hop = 0; hop < 4; hop++) {
    const allowed = isAllowedBilibiliUrl(currentUrl)
    if (!allowed) {
      return json({ success: false, message: '仅支持解析 Bilibili 官方链接' })
    }

    try {
      const response = await fetch(allowed.toString(), {
        method: 'GET',
        redirect: 'manual',
        headers: {
          'User-Agent': 'Mozilla/5.0 (compatible; DiscussionBot/1.0)',
        },
      })

      const location = response.headers.get('location')
      if (!location) {
        break
      }

      const nextUrl = new URL(location, allowed).toString()
      const parsed = parseBilibiliInput(nextUrl)
      if (parsed) {
        return json({ success: true, ...parsed })
      }
      currentUrl = nextUrl
    }
    catch {
      return json({ success: false, message: '短链解析失败，请直接粘贴完整的 Bilibili 视频地址' })
    }
  }

  const finalParsed = parseBilibiliInput(currentUrl)
  if (finalParsed) {
    return json({ success: true, ...finalParsed })
  }

  return json({ success: false, message: '未能从该短链中解析出 Bilibili 视频 BV/AV 号' })
}
