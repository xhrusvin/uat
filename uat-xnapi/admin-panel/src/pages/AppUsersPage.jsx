import { useCallback, useEffect, useRef, useState } from 'react'
import { usersApi } from '../services/api'
import Pagination from '../components/Pagination'
import UserDrawer from '../components/UserDrawer'

function StatusBadge({ status }) {
  const cls = status?.toLowerCase() === 'enabled'  ? 'badge-enabled'
    : status?.toLowerCase() === 'disabled' ? 'badge-disabled'
    : 'badge-default'
  return <span className={cls}>{status || '—'}</span>
}

function LoginBadge({ enabled }) {
  return enabled
    ? <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-xs font-medium bg-green-50 text-green-700">
        <svg className="w-3 h-3" fill="none" stroke="currentColor" viewBox="0 0 24 24">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M5 13l4 4L19 7" />
        </svg>
        Login enabled
      </span>
    : <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full text-xs font-medium bg-red-50 text-red-700">
        <svg className="w-3 h-3" fill="none" stroke="currentColor" viewBox="0 0 24 24">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M6 18L18 6M6 6l12 12" />
        </svg>
        Login blocked
      </span>
}

function Avatar({ user }) {
  const i = user.first_name?.[0]?.toUpperCase() || user.email?.[0]?.toUpperCase() || '?'
  return (
    <div className="w-8 h-8 rounded-full flex items-center justify-center text-xs font-bold flex-shrink-0"
         style={{ backgroundColor: '#e8f5ec', color: '#1e7a38' }}>{i}</div>
  )
}

export default function AppUsersPage() {
  const [users, setUsers]     = useState([])
  const [total, setTotal]     = useState(0)
  const [page, setPage]       = useState(1)
  const [perPage, setPerPage] = useState(20)
  const [search, setSearch]   = useState('')
  const [status, setStatus]   = useState('')
  const [source, setSource]   = useState('')
  const [role, setRole]       = useState('')
  const [sources, setSources] = useState([])
  const [loading, setLoading] = useState(false)
  const [error, setError]     = useState(null)
  const [selectedId, setSelectedId] = useState(null)

  const [searchInput, setSearchInput] = useState('')
  const debounceRef = useRef(null)
  const abortRef    = useRef(null)

  const fetchUsers = useCallback(async (overrides = {}) => {
    const p        = overrides.page    ?? page
    const limit    = overrides.perPage ?? perPage
    const q        = overrides.search  ?? search
    const st       = overrides.status  ?? status
    const src      = overrides.source  ?? source
    const rl       = overrides.role    ?? role

    if (abortRef.current) abortRef.current.abort()
    const controller = new AbortController()
    abortRef.current = controller

    setLoading(true)
    setError(null)
    try {
      const params = { skip: (p - 1) * limit, limit }
      if (q)   params.search = q
      if (st)  params.status = st
      if (src) params.source = src
      if (rl)  params.role   = rl
      const { data } = await usersApi.appUsers(params, controller.signal)
      if (controller.signal.aborted) return
      setUsers(data.users || [])
      setTotal(data.total || 0)
      setLoading(false)
    } catch (err) {
      if (err.name === 'CanceledError' || err.code === 'ERR_CANCELED') return
      if (controller.signal.aborted) return
      setError(err.response?.data?.detail || 'Failed to load application users')
      setLoading(false)
    }
  }, [page, perPage, search, status, source, role])

  useEffect(() => {
    fetchUsers()
    usersApi.sources()
      .then(({ data }) => setSources(data.sources || []))
      .catch(() => setSources(['recruitment', 'recruitment/staff']))
    return () => { if (abortRef.current) abortRef.current.abort() }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const handleSearchChange = (val) => {
    setSearchInput(val)
    clearTimeout(debounceRef.current)
    debounceRef.current = setTimeout(() => {
      setSearch(val); setPage(1)
      fetchUsers({ search: val, page: 1 })
    }, 500)
  }

  const handleStatus = (val) => { setStatus(val); setPage(1); fetchUsers({ status: val, page: 1 }) }
  const handleSource = (val) => { setSource(val); setPage(1); fetchUsers({ source: val, page: 1 }) }
  const handleRole   = (val) => { setRole(val);   setPage(1); fetchUsers({ role: val, page: 1 }) }
  const handlePage   = (p)   => { setPage(p); fetchUsers({ page: p }) }
  const handlePerPage = (n)  => { setPerPage(n); setPage(1); fetchUsers({ perPage: n, page: 1 }) }

  const handleClearAll = () => {
    setSearchInput(''); setSearch(''); setStatus(''); setSource(''); setRole(''); setPage(1)
    fetchUsers({ search: '', status: '', source: '', role: '', page: 1 })
  }

  const hasFilters = search || status || source || role
  const sourceOptions = sources.length ? sources : ['recruitment', 'recruitment/staff']

  return (
    <div className="p-8">
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-gray-900">Application Users</h1>
          <p className="text-sm text-gray-500 mt-0.5">
            {loading
              ? 'Loading…'
              : `${total} user${total !== 1 ? 's' : ''} with credentials for this app`}
          </p>
        </div>
      </div>

      {/* Filters */}
      <div className="card mb-5 p-4">
        <div className="flex flex-wrap gap-3 items-center">
          <div className="relative flex-1 min-w-48">
            <svg className="w-4 h-4 text-gray-400 absolute left-3 top-1/2 -translate-y-1/2"
              fill="none" stroke="currentColor" viewBox="0 0 24 24">
              <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2}
                d="M21 21l-6-6m2-5a7 7 0 11-14 0 7 7 0 0114 0z" />
            </svg>
            <input type="text" className="input pl-9" placeholder="Search name, email, phone…"
              value={searchInput} onChange={(e) => handleSearchChange(e.target.value)} />
          </div>

          <div className="flex items-center gap-2">
            <span className="text-sm text-gray-500 whitespace-nowrap">Status</span>
            <select value={status} onChange={(e) => handleStatus(e.target.value)}
                    className="input w-32 py-1.5">
              <option value="">All</option>
              <option value="Enabled">Enabled</option>
              <option value="Disabled">Disabled</option>
            </select>
          </div>

          <div className="flex items-center gap-2">
            <span className="text-sm text-gray-500 whitespace-nowrap">Source</span>
            <select value={source} onChange={(e) => handleSource(e.target.value)}
                    className="input w-44 py-1.5">
              <option value="">All</option>
              {sourceOptions.map((opt) => <option key={opt} value={opt}>{opt}</option>)}
              <option value="recruitment*">recruitment + staff</option>
              <option value="none">No source</option>
            </select>
          </div>

          <div className="flex items-center gap-2">
            <span className="text-sm text-gray-500 whitespace-nowrap">Role</span>
            <select value={role} onChange={(e) => handleRole(e.target.value)}
                    className="input w-32 py-1.5">
              <option value="">All</option>
              <option value="admin">Admin</option>
              <option value="user">User</option>
            </select>
          </div>

          {hasFilters && (
            <button onClick={handleClearAll} className="btn-secondary flex items-center gap-1.5 text-sm">
              <svg className="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M6 18L18 6M6 6l12 12" />
              </svg>
              Clear all
            </button>
          )}

          <div className="flex-1" />

          <div className="flex items-center gap-2">
            <span className="text-sm text-gray-500 whitespace-nowrap">Show</span>
            <select value={perPage} onChange={(e) => handlePerPage(Number(e.target.value))}
                    className="input w-20 py-1.5">
              {[10, 20, 50, 100].map((n) => <option key={n} value={n}>{n}</option>)}
            </select>
          </div>

          <button onClick={() => fetchUsers()} disabled={loading}
                  className="btn-secondary flex items-center gap-2 py-2">
            <svg className={`w-4 h-4 ${loading ? 'animate-spin' : ''}`}
              fill="none" stroke="currentColor" viewBox="0 0 24 24">
              <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2}
                d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15" />
            </svg>
            Refresh
          </button>
        </div>
      </div>

      {error && (
        <div className="mb-4 px-4 py-3 bg-red-50 border border-red-200 rounded-lg flex items-center justify-between text-sm text-red-700">
          <span>{error}</span>
          <button onClick={() => fetchUsers()} className="ml-4 font-medium underline">Retry</button>
        </div>
      )}

      <div className="card overflow-hidden">
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="border-b border-gray-200 bg-gray-50">
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">User</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Email</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Phone</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Role</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Source</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Status</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Login</th>
                <th className="text-left px-5 py-3 text-xs font-medium text-gray-500 uppercase tracking-wide">Joined</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-gray-100">
              {loading ? (
                Array.from({ length: 8 }).map((_, i) => (
                  <tr key={i}>{Array.from({ length: 8 }).map((_, j) => (
                    <td key={j} className="px-5 py-3.5">
                      <div className="h-4 bg-gray-100 rounded animate-pulse" />
                    </td>
                  ))}</tr>
                ))
              ) : !error && users.length === 0 ? (
                <tr><td colSpan={8} className="px-5 py-16 text-center text-sm text-gray-400">
                  No application users found{hasFilters ? ' — try adjusting your filters' : ''}
                </td></tr>
              ) : (
                users.map((u) => (
                  <tr key={u.id}
                      className={`hover:bg-gray-50 ${u.is_admin ? '' : 'cursor-pointer'}`}
                      title={u.is_admin ? 'Admin accounts are not editable here' : ''}
                      onClick={() => { if (!u.is_admin) setSelectedId(u.id) }}>
                    <td className="px-5 py-3.5">
                      <div className="flex items-center gap-3">
                        <Avatar user={u} />
                        <span className="font-medium text-gray-900">{u.full_name || '—'}</span>
                      </div>
                    </td>
                    <td className="px-5 py-3.5 text-gray-600">{u.email || '—'}</td>
                    <td className="px-5 py-3.5 text-gray-500">{u.phone || '—'}</td>
                    <td className="px-5 py-3.5">
                      <span className={`px-1.5 py-0.5 rounded text-xs font-medium ${
                        u.is_admin ? 'bg-purple-100 text-purple-700' : 'bg-gray-100 text-gray-600'}`}>
                        {u.is_admin ? 'Admin' : 'User'}
                      </span>
                    </td>
                    <td className="px-5 py-3.5">
                      {u.source
                        ? <span className="px-1.5 py-0.5 rounded text-xs font-medium bg-slate-100 text-slate-700 whitespace-nowrap">{u.source}</span>
                        : <span className="text-gray-400 text-xs">—</span>}
                    </td>
                    <td className="px-5 py-3.5"><StatusBadge status={u.status} /></td>
                    <td className="px-5 py-3.5"><LoginBadge enabled={u.login_enabled} /></td>
                    <td className="px-5 py-3.5 text-gray-400 text-xs">
                      {u.created_at ? new Date(u.created_at).toLocaleDateString('en-GB', {
                        day: '2-digit', month: 'short', year: 'numeric'
                      }) : '—'}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
        <Pagination page={page} perPage={perPage} total={total} onPage={handlePage} />
      </div>

      {selectedId && <UserDrawer userId={selectedId} onClose={() => setSelectedId(null)} />}
    </div>
  )
}
