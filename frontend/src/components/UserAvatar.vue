<script setup lang="ts">
import { ref, watch } from 'vue'
import { media } from '../api/discovery'
import type { Account } from '../api/types'
const props = defineProps<{ user?: Account; size?: number }>()
const failed = ref(false)
watch(
  () => props.user?.avatar_url,
  () => (failed.value = false),
)
</script>
<template>
  <span class="avatar" :style="{ width: (size || 38) + 'px', height: (size || 38) + 'px' }"
    ><img
      v-if="user?.avatar_url && !failed"
      :src="media(user.avatar_url)"
      alt=""
      @error="failed = true"
    /><template v-else>{{ user?.username?.slice(0, 1) || 'G' }}</template></span
  >
</template>
