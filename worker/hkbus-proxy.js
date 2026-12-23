/**
 * HKBus Live — Optional Lightweight Cloudflare Worker Proxy (Phase 2 Ready)
 *
 * Phase 1 (KMB, LWB, CTB) connects directly from the browser to data.gov.hk
 * with native CORS support — NO Worker is required for Phase 1!
 *
 * Deploy this Worker later in Phase 2 when adding operators that need CORS
 * proxying or POST translation:
 *   - GET /mtr-bus?route=K51&lang=zh   -> POST rt.data.gov.hk/v1/transport/mtr/bus/getSchedule
 *   - GET /nlb?routeId=1&stopId=1&lang=zh -> GET rt.data.gov.hk/v2/transport/nlb/stop.php
 *   - GET /td-news                     -> Transport Department Special Traffic News XML
 */

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
};

export default {
  async fetch(request) {
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    const url = new URL(request.url);

    try {
      if (url.pathname === '/mtr-bus') {
        const routeName = (url.searchParams.get('route') || '').trim().toUpperCase();
        const language = (url.searchParams.get('lang') || 'zh').trim().toLowerCase();
        if (!routeName) {
          return jsonResponse({ error: 'Missing route parameter' }, 400);
        }
        const upstream = await fetch('https://rt.data.gov.hk/v1/transport/mtr/bus/getSchedule', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ language, routeName }),
          cf: { cacheTtl: 15, cacheEverything: true },
        });
        const text = await upstream.text();
        return new Response(text, {
          status: upstream.status,
          headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'public, max-age=15' },
        });
      }

      if (url.pathname === '/nlb') {
        const routeId = (url.searchParams.get('routeId') || '').trim();
        const stopId = (url.searchParams.get('stopId') || '').trim();
        const language = (url.searchParams.get('lang') || 'zh').trim();
        if (!routeId || !stopId) {
          return jsonResponse({ error: 'Missing routeId or stopId' }, 400);
        }
        const target = `https://rt.data.gov.hk/v2/transport/nlb/stop.php?action=estimatedArrivals&routeId=${encodeURIComponent(routeId)}&stopId=${encodeURIComponent(stopId)}&language=${encodeURIComponent(language)}`;
        const upstream = await fetch(target, { cf: { cacheTtl: 15, cacheEverything: true } });
        const text = await upstream.text();
        return new Response(text, {
          status: upstream.status,
          headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'public, max-age=15' },
        });
      }

      return jsonResponse({
        service: 'hkbus-proxy',
        status: 'ok',
        endpoints: ['/mtr-bus?route=K51&lang=zh', '/nlb?routeId=1&stopId=1&lang=zh'],
      }, 200);
    } catch (err) {
      return jsonResponse({ error: String(err && err.message ? err.message : err) }, 502);
    }
  },
};

function jsonResponse(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8' },
  });
}
