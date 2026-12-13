<script setup lang="ts">
import AppShell from './components/AppShell.vue'
import Toaster from './components/Toaster.vue'
import { useAuthStore } from './stores/auth'
const auth = useAuthStore()
</script>
<template>
  <AppShell
    ><RouterView v-slot="{ Component, route }">
      <KeepAlive :key="auth.claims?.account_id" include="Discover,UserProfileView" :max="3">
        <component
          :is="Component"
          :key="
            (route.name === 'video-detail' ? 'player' : route.fullPath) +
            '-' +
            $router.options.history.state.position
          "
        /> </KeepAlive></RouterView></AppShell
  ><Toaster />
</template>
