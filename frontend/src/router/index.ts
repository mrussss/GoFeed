import { createRouter, createWebHistory } from 'vue-router'
import { useAuthStore } from '../stores/auth'
import Home from '../views/HomeView.vue'
const discover = () => import('../views/Discover.vue')
const account = () => import('../views/AccountView.vue')
const secure = { requiresAuth: true }
const router = createRouter({
  history: createWebHistory(),
  scrollBehavior: (_to, _from, saved) => saved || { top: 0 },
  routes: [
    { path: '/', component: Home },
    { path: '/feed', redirect: '/' },
    { path: '/following', component: Home, meta: secure },
    { path: '/video/:id', name: 'video-detail', component: Home },
    { path: '/discover', component: discover },
    { path: '/search', component: discover },
    { path: '/topic/:tag', component: discover },
    { path: '/hot', redirect: '/discover?tab=hot' },
    { path: '/u/:id', component: () => import('../views/UserProfileView.vue') },
    { path: '/video', component: () => import('../views/VideoView.vue'), meta: secure },
    { path: '/notifications', component: () => import('../views/Notifications.vue'), meta: secure },
    { path: '/messages/:peerId?', component: () => import('../views/MessageView.vue'), meta: secure },
    { path: '/account', component: account },
    { path: '/account/register', component: account },
    { path: '/account/change-password', component: account, meta: secure },
    { path: '/settings', component: account, meta: secure },
    { path: '/:pathMatch(.*)*', redirect: '/' },
  ],
})
router.beforeEach((to) => {
  if (to.meta.requiresAuth && !useAuthStore().isLoggedIn)
    return { path: '/account', query: { redirect: to.fullPath } }
})
export default router
