export interface ParsedBilibiliVideo {
  bvid?: string
  aid?: string
  page: number
  embedUrl: string
}

const BVID_PATTERN = /\b(BV[0-9A-Za-z]{10})\b/
const AID_URL_PATTERN = /(?:bilibili\.com\/video\/av|[?&]aid=)(\d+)/i
const BARE_AID_PATTERN = /^av(\d+)$/i
const PAGE_PARAM_PATTERN = /[?&](?:p|page)=(\d+)/i
const B23_URL_PATTERN = /https?:\/\/(?:www\.)?(?:b23\.tv|bili2233\.cn)\/[0-9A-Za-z_-]+/i
const STANDALONE_BILIBILI_URL_PATTERN = /^<?(https?:\/\/(?:www\.|m\.)?bilibili\.com\/video\/(?:BV[0-9A-Za-z]{10}|av\d+)\/?(?:\?[^\s<>]*)?(?:#[^\s<>]*)?|https?:\/\/player\.bilibili\.com\/player\.html\?[^\s<>]+)>?$/i

function parsePageNumber(input: string): number {
  const match = input.match(PAGE_PARAM_PATTERN)
  if (!match?.[1]) {
    return 1
  }
  const page = Number.parseInt(match[1], 10)
  return Number.isFinite(page) && page > 0 ? page : 1
}

export function buildBilibiliEmbedUrl(video: { bvid?: string, aid?: string, page?: number }): string {
  const params = new URLSearchParams()
  if (video.bvid) {
    params.set('bvid', video.bvid)
  }
  else if (video.aid) {
    params.set('aid', video.aid)
  }
  const page = video.page && video.page > 0 ? Math.floor(video.page) : 1
  params.set('page', String(page))
  params.set('autoplay', '0')
  return `https://player.bilibili.com/player.html?${params.toString()}`
}

export function parseBilibiliInput(raw: string): ParsedBilibiliVideo | null {
  const text = String(raw || '').trim()
  if (!text) {
    return null
  }

  const page = parsePageNumber(text)

  const bvidMatch = text.match(BVID_PATTERN)
  if (bvidMatch?.[1]) {
    const bvid = bvidMatch[1]
    return {
      bvid,
      page,
      embedUrl: buildBilibiliEmbedUrl({ bvid, page }),
    }
  }

  const aidUrlMatch = text.match(AID_URL_PATTERN)
  if (aidUrlMatch?.[1]) {
    const aid = aidUrlMatch[1]
    return {
      aid,
      page,
      embedUrl: buildBilibiliEmbedUrl({ aid, page }),
    }
  }

  const bareAidMatch = text.match(BARE_AID_PATTERN)
  if (bareAidMatch?.[1]) {
    const aid = bareAidMatch[1]
    return {
      aid,
      page: 1,
      embedUrl: buildBilibiliEmbedUrl({ aid, page: 1 }),
    }
  }

  return null
}

export function extractB23ShortUrl(raw: string): string | null {
  const match = String(raw || '').match(B23_URL_PATTERN)
  return match?.[0] ?? null
}

export function buildBilibiliIframeHtml(embedUrl: string): string {
  return `<iframe class="w-full h-[220px] md:h-[420px] my-2" src="${embedUrl}" scrolling="no" border="0" frameborder="no" framespacing="0" allowfullscreen="true"> </iframe>`
}

export function transformBilibiliMarkdown(markdown: string): string {
  if (!markdown || !/bilibili\.com/i.test(markdown)) {
    return markdown
  }

  const lines = markdown.split('\n')
  let inFence = false
  let fenceChar = ''
  let fenceLen = 0

  return lines.map((line) => {
    const trimmed = line.trim()
    const fenceMatch = trimmed.match(/^(`{3,}|~{3,})/)
    if (fenceMatch) {
      const marker = fenceMatch[1]
      if (!inFence) {
        inFence = true
        fenceChar = marker[0]
        fenceLen = marker.length
      }
      else if (marker[0] === fenceChar && marker.length >= fenceLen && trimmed === marker) {
        inFence = false
        fenceChar = ''
        fenceLen = 0
      }
      return line
    }

    if (inFence) {
      return line
    }

    const standaloneMatch = trimmed.match(STANDALONE_BILIBILI_URL_PATTERN)
    if (!standaloneMatch?.[1]) {
      return line
    }

    const parsed = parseBilibiliInput(standaloneMatch[1])
    if (!parsed) {
      return line
    }

    return buildBilibiliIframeHtml(parsed.embedUrl)
  }).join('\n')
}
