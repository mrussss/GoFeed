<script setup lang="ts">
import AppShell from './components/AppShell.vue'
import Toaster from './components/Toaster.vue'
import { useAuthStore } from './stores/auth'
const auth = useAuthStore()
</script>
<template>
  <AppShell><RouterView :key="$route.fullPath + '-' + auth.claims?.account_id" /></AppShell><Toaster />
</template>
