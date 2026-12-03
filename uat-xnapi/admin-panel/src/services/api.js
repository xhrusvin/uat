import axios from 'axios'

const BASE_URL = import.meta.env.VITE_API_URL || ''
const API_KEY  = import.meta.env.VITE_API_KEY  || 'xh-uat-9f4a2c8b1d6e3f7a0b5c9d2e4f8a1b3c'

// ── Auth client — JWT token ───────────────────────────────────────────────────
const authClient   = axios.create({ baseURL: BASE_URL, timeout: 120000 })
authClient.interceptors.request.use((config) => {
  const token = localStorage.getItem('xh_admin_token')
  if (token) config.headers.Authorization = `Bearer ${token}`
  return config
})

// ── Users client — API key for all /users/ calls ─────────────────────────────
const usersClient = axios.create({ baseURL: BASE_URL, timeout: 120000 })
usersClient.interceptors.request.use((config) => {
  config.headers.Authorization = `Bearer ${API_KEY}`
  return config
})

export const authApi = {
  login: (email, password) => authClient.post('/auth/login', { email, password }),
  me:    ()                 => authClient.get('/auth/me'),
}

export const shiftsDbApi = {
  list:   (body)   => usersClient.post('/shifts-db/', body),
  get:    (id)     => usersClient.get(`/shifts-db/${id}`),
  detail: (id)     => usersClient.post('/shifts-db/detail', { id }),
}

// No auth required
const publicClient = axios.create({ baseURL: BASE_URL, timeout: 120000 })

export const recruitmentsApi = {
  detail: (id) => publicClient.post('/recruitments/detail', { _id: id }),
  userDocumentList: (staffId, documentId) =>
    publicClient.post('/recruitments/user-document-list', {
      staff_id:    staffId,
      document_id: documentId || null,
    }),
}

export const clientsApi = {
  sync:    (payload) => usersClient.post('/clients/sync', payload),
  list:    (params)  => usersClient.get('/clients/', { params }),
  get:     (id)      => usersClient.get(`/clients/${id}`),
}

export const endReasonsApi = {
  list:    ()         => usersClient.get('/outreach-end-reasons/'),
  create:  (data)     => usersClient.post('/outreach-end-reasons/', data),
  update:  (id, data) => usersClient.patch(`/outreach-end-reasons/${id}`, data),
  delete:  (id)       => usersClient.delete(`/outreach-end-reasons/${id}`),
}

export const activitiesApi = {
  listTypes:  ()       => usersClient.get('/activities/types'),
  createType: (data)   => usersClient.post('/activities/types', data),
  updateType: (id, d)  => usersClient.patch(`/activities/types/${id}`, d),
  deleteType: (id)     => usersClient.delete(`/activities/types/${id}`),
  list:       (body)   => usersClient.post('/activities/list', body),
  create:     (data)   => usersClient.post('/activities/', data),
  get:        (id)     => usersClient.get(`/activities/${id}`),
  delete:     (id)     => usersClient.delete(`/activities/${id}`),
}

export const userTypesApi = {
  list:    (body)     => usersClient.post('/user-types/', body),
  create:  (data)     => usersClient.post('/user-types/create', data),
  update:  (id, data) => usersClient.patch(`/user-types/${id}`, data),
  delete:  (id)       => usersClient.delete(`/user-types/${id}`),
}

export const sequencesApi = {
  list:    (params) => usersClient.get('/sequences/', { params }),
  create:  (data)   => usersClient.post('/sequences/', data),
  update:  (id, data) => usersClient.patch(`/sequences/${id}`, data),
  delete:  (id)     => usersClient.delete(`/sequences/${id}`),
}

export const criteriaApi = {
  list:    (params) => usersClient.get('/criteria/', { params }),
  create:  (data)   => usersClient.post('/criteria/', data),
  update:  (id, data) => usersClient.patch(`/criteria/${id}`, data),
  delete:  (id)     => usersClient.delete(`/criteria/${id}`),
}

export const commonApi = {
  clientTypeList:         () => usersClient.get('/common/client-type-list'),
  clientTypesFromDb:      () => usersClient.get('/common/client-types'),
  clientDetail:           (id) => usersClient.post('/common/client-detail', { client_id: id }),
  administrationUserList: () => usersClient.get('/common/administration-user-list'),
}

export const shiftsApi = {
  syncDetail: (data) => usersClient.post('/shifts/sync-detail', data),
  list: (payload) => usersClient.post('/shifts/list', payload),
}

export const usersApi = {
  // signal is an AbortController.signal — cancels the request if a new one starts
  list:             (params, signal) => usersClient.get('/users/', { params, signal }),
  sources:          ()               => usersClient.get('/users/sources'),
  appUsers:         (params, signal) => usersClient.get('/users/app-users', { params, signal }),
  get:              (id)             => usersClient.get(`/users/${id}`),
  update:           (id, data)       => usersClient.patch(`/users/${id}`, data),
  updateStatus:     (id, status)     => usersClient.patch(`/users/${id}/status`, { status }),
  delete:           (id)             => usersClient.delete(`/users/${id}`),
  documentUploaded: (data)           => usersClient.post('/webhook/document-uploaded', data),
  shiftUpdated:     (data)           => usersClient.post('/webhook/shift-updated', data),
  staffUpdated:     (data)           => usersClient.post('/webhook/staff-updated', data),
}

export const promptsApi = {
  list:   (body)     => usersClient.post('/prompts/', body),
  byDocumentType: (name) => usersClient.get('/prompts/by-document-type', { params: { name } }),
  create: (data)     => usersClient.post('/prompts/create', data),
  update: (id, data) => usersClient.patch(`/prompts/${id}`, data),
  delete: (id)       => usersClient.delete(`/prompts/${id}`),
}

export const userSubTypesApi = {
  list:      ()          => usersClient.get('/user-sub-types/'),
  userTypes: ()          => usersClient.get('/user-sub-types/user-types'),
  create:    (data)      => usersClient.post('/user-sub-types/create', data),
  update:    (id, data)  => usersClient.patch(`/user-sub-types/${id}`, data),
  delete:    (id)        => usersClient.delete(`/user-sub-types/${id}`),
}

export const watiApi = {
  broadcasts:  (p)    => usersClient.get('/wati/broadcasts', { params: p }),
  messages:    (p)    => usersClient.get('/wati/messages', { params: p }),
  responses:   (p)    => usersClient.get('/wati/responses', { params: p }),
  usersList:   (p)    => usersClient.get('/users/', { params: p }),
  broadcast:   (data) => usersClient.post('/wati/broadcast', data),
}

export const webhookApi = {
  clientUpdated: (params) => usersClient.get('/webhook/client-updated', { params }),
}

export const userTypeListApi = {
  sync:         ()       => usersClient.get('/user-types/sync-from-upstream'),
  syncSubTypes: (xn_id)  => usersClient.get(`/user-types/sync-sub-types/${xn_id}`),
}

export const visaTypesApi = {
  list:   ()          => usersClient.get('/visa-types/'),
  create: (data)      => usersClient.post('/visa-types/create', data),
  update: (id, data)  => usersClient.patch(`/visa-types/${id}`, data),
  delete: (id)        => usersClient.delete(`/visa-types/${id}`),
}

export const qqiStatusesApi = {
  list:   ()          => usersClient.get('/qqi-statuses/'),
  create: (data)      => usersClient.post('/qqi-statuses/create', data),
  update: (id, data)  => usersClient.patch(`/qqi-statuses/${id}`, data),
  delete: (id)        => usersClient.delete(`/qqi-statuses/${id}`),
}

export const qqiApi = {
  list: () => usersClient.get('/common/qqi-status-list'),
}

export const gendersApi = {
  list:   ()          => usersClient.get('/genders/'),
  create: (data)      => usersClient.post('/genders/create', data),
  update: (id, data)  => usersClient.patch(`/genders/${id}`, data),
  delete: (id)        => usersClient.delete(`/genders/${id}`),
}

export const sessionUsersApi = {
  list:   (params) => usersClient.get('/session-users/', { params }),
  create: (data)   => usersClient.post('/session-users/create', data),
  update: (id, d)  => usersClient.patch(`/session-users/${id}`, d),
  delete: (id)     => usersClient.delete(`/session-users/${id}`),
}

export default authClient
