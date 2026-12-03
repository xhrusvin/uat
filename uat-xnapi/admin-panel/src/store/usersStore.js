import { create } from 'zustand'

// Pure state store — NO fetching logic inside
// All fetching is done by the UsersPage component
export const useUsersStore = create((set) => ({
  users: [],
  total: 0,
  page: 1,
  perPage: 20,
  search: '',
  status: '',
  source: '',
  sources: [],
  dateFrom: '',
  dateTo: '',
  listLoading: false,
  drawerLoading: false,
  saving: false,
  error: null,
  selectedUser: null,

  // ── Simple setters — just update state, no side effects ───────────────────
  setPage:    (page)    => set({ page }),
  setPerPage: (perPage) => set({ perPage, page: 1 }),
  setSearch:  (search)  => set({ search, page: 1 }),
  setStatus:  (status)  => set({ status, page: 1 }),
  setSource:  (source)  => set({ source, page: 1 }),
  setSources: (sources) => set({ sources }),
  setDateRange: (dateFrom, dateTo) => set({ dateFrom, dateTo, page: 1 }),
  clearFilters: () =>
    set({ search: '', status: '', source: '', dateFrom: '', dateTo: '', page: 1 }),

  // ── Loading state setters (called by the component) ───────────────────────
  setListLoading: (v) => set({ listLoading: v }),
  setError:       (v) => set({ error: v }),
  setUsers:       (users, total) => set({ users, total, listLoading: false, error: null }),

  // ── Drawer ────────────────────────────────────────────────────────────────
  setSelectedUser:  (user) => set({ selectedUser: user, drawerLoading: false }),
  setDrawerLoading: (v)    => set({ drawerLoading: v }),
  clearSelected:    ()     => set({ selectedUser: null }),

  // ── Update user in list after save ────────────────────────────────────────
  updateUserInList: (id, data) =>
    set((s) => ({
      saving: false,
      selectedUser: data,
      users: s.users.map((u) => (u.id === id ? data : u)),
    })),
  setSaving: (v) => set({ saving: v }),

  // Merge partial fields into one row (and the open drawer) without a refetch
  patchUserInList: (id, patch) =>
    set((s) => ({
      users: s.users.map((u) => (u.id === id ? { ...u, ...patch } : u)),
      selectedUser: s.selectedUser?.id === id ? { ...s.selectedUser, ...patch } : s.selectedUser,
    })),
}))
