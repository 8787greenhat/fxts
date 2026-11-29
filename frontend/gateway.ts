export interface Session {
  access_token: string
  refresh_token: string
}

export interface Account {
  account_id: string
  alias: string
  status: 'active' | 'deleted'
  balance: string | null
  quota: string | null
  open_orders: number | null
  used_margin: string | null
  provisioned: boolean
  created_at: string
}

export interface Order {
  order_id: string
  account_id: string
  symbol: string
  side: 'buy' | 'sell'
  amount: number
  status: 'open' | 'closed'
  open_price: string
  margin: string
  created_at: string
  close: {
    close_id: string
    source: string
    close_price: string
    balance_change: string
    created_at: string
  } | null
}

export type OrderCommand =
  | { action: 'place'; account_id: string; symbol: string; side: Order['side']; amount: number }
  | { action: 'close'; account_id: string; order_id: string }

export interface OrderReceipt {
  order_id: string
  status: 'pending'
}

// Quote is one symbol of GET /quotes: the gateway's newest price for it, stamped by the
// batch that carried it. A symbol with no price inside the gateway's freshness window is
// absent rather than answered at its last known value, so an absent symbol means "no price
// right now" and not "this pair does not exist" (docs/fxts_gateway/API.md).
export interface Quote {
  symbol: string
  ask: string
  bid: string
  timestamp: string
}

export const MAX_ORDER_AMOUNT = 1_000_000_000

export function isValidOrderAmount(amount: number) {
  return Number.isInteger(amount) && amount > 0 && amount <= MAX_ORDER_AMOUNT
}

export class GatewayError extends Error {
  readonly status: number
  readonly code: string

  constructor(status: number, code: string, message: string) {
    super(message)
    this.status = status
    this.code = code
  }
}

export function createGateway(baseUrl: string, send: typeof fetch = fetch) {
  const base = baseUrl.replace(/\/+$/, '')

  async function request<T>(path: string, token?: string, body?: object): Promise<T> {
    const headers = new Headers({ Accept: 'application/json' })
    if (token) headers.set('Authorization', 'Bearer ' + token)
    if (body) headers.set('Content-Type', 'application/json')
    const response = await send(base + path, {
      method: body ? 'POST' : 'GET',
      headers,
      body: body ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(12_000),
    })
    if (!response.ok) {
      const payload = await response.json().catch(() => null)
      throw new GatewayError(response.status, payload?.error?.code ?? 'request_failed',
        payload?.error?.message ?? 'Gateway 回應錯誤（' + response.status + '）')
    }
    if (response.status === 204) return undefined as T
    return response.json()
  }

  return {
    login: (username: string, password: string) =>
      request<Session>('/auth/login', undefined, { username, password }),
    refresh: (refresh_token: string) =>
      request<Session>('/auth/refresh', undefined, { refresh_token }),
    logout: (refresh_token: string) =>
      request<void>('/auth/logout', undefined, { refresh_token }),
    accounts: (access: string) => request<{ items: Account[] }>('/accounts', access),
    // quotes is the snapshot the quote socket would open with, asked for as a body: a
    // browser cannot put a token on an upgrade, so this is the only way a page sees a
    // price (docs/adr/fxts_gateway/0018).
    quotes: (access: string) => request<{ items: Quote[] }>('/quotes', access),
    orders: (access: string, accountId: string) =>
      request<{ items: Order[]; next_cursor: string | null }>(
        '/orders?' + new URLSearchParams({ account_id: accountId }), access),
    submitOrder: (access: string, command: OrderCommand) =>
      request<OrderReceipt>('/orders', access, command),
  }
}

export function createAuthenticatedGateway(
  gateway: ReturnType<typeof createGateway>,
  initialSession: Session,
  onExpired: () => void,
) {
  let session = initialSession
  let active = true
  let refreshInFlight: Promise<void> | undefined

  function expire() {
    if (!active) return
    active = false
    onExpired()
  }

  function accessToken() {
    if (!active) throw new GatewayError(401, 'session_ended', '請重新登入。')
    return session.access_token
  }

  async function authenticatedRead<T>(read: (token: string) => Promise<T>): Promise<T> {
    const usedToken = accessToken()
    try {
      return await read(usedToken)
    } catch (error) {
      if (!(error instanceof GatewayError) || error.status !== 401) throw error
      if (error.code !== 'token_expired') {
        expire()
        throw error
      }
    }

    if (accessToken() === usedToken) {
      refreshInFlight ??= gateway.refresh(session.refresh_token).then(nextSession => {
        session = nextSession
      }).catch(error => {
        if (error instanceof GatewayError && [401, 403].includes(error.status)) expire()
        throw error
      }).finally(() => { refreshInFlight = undefined })
      await refreshInFlight
    }
    try {
      return await read(accessToken())
    } catch (error) {
      if (error instanceof GatewayError && error.status === 401) expire()
      throw error
    }
  }

  return {
    accounts: () => authenticatedRead(gateway.accounts),
    orders: (accountId: string) => authenticatedRead(token => gateway.orders(token, accountId)),
    // A poll every second is what makes this read the most frequent one a session makes,
    // so it shares the refresh a token_expired poll needs rather than ending the session.
    quotes: () => authenticatedRead(gateway.quotes),
    async submitOrder(command: OrderCommand) {
      await refreshInFlight
      try {
        return await gateway.submitOrder(accessToken(), command)
      } catch (error) {
        if (error instanceof GatewayError && error.status === 401 && error.code !== 'token_expired') {
          expire()
        }
        throw error
      }
    },
    async logout() {
      if (!active) return
      active = false
      await refreshInFlight?.catch(() => undefined)
      await gateway.logout(session.refresh_token)
    },
  }
}
