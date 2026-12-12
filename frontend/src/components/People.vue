<script setup lang="ts">
import type { Account } from '../api/types'
import UserAvatar from './UserAvatar.vue'
import { ChevronRight } from 'lucide-vue-next'
defineProps<{ users: Account[] }>()
</script>
<template>
  <RouterLink class="row person" v-for="u in users" :key="u.id" :to="'/u/' + u.id"
    ><UserAvatar :user="u" :size="50" />
    <div style="flex: 1">
      <b>{{ u.username }}</b>
      <p class="muted">{{ u.bio }}</p>
    </div>
    <ChevronRight
  /></RouterLink>
</template>
