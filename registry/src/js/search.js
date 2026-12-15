/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

(function() {
  let pagefind = null;
  let currentFilter = 'all';
  let currentQuery = '';
  let selectedIndex = 0;
  let currentResults = [];
  let searchId = 0;
  const trackSearch = window.createRegistrySearchTracker('registry');

  // Type labels/icons loaded from types.json (injected via base.njk)
  const typeLabels = {};
  const typeIcons = {};
  try {
    const typesEl = document.getElementById('types-data');
    if (typesEl) {
      for (const t of JSON.parse(typesEl.textContent)) {
        typeLabels[t.id] = t.label;
        typeIcons[t.id] = t.icon;
      }
    }
  } catch (_) {
    // Fallback: empty objects — badges show raw type name, icons fall back to first letter
  }

  // Kept in sync by hand with normalize() in provider-filters.js and
  // src/_data/providerKeywordMatch.js (this file and provider-filters.js are
  // browser IIFEs; providerKeywordMatch runs at build time under CommonJS),
  // so none of the three can share an implementation. If they drift,
  // 'mistral-ai' stops matching "Mistral AI".
  function normalize(text) {
    return text.toLowerCase().replace(/[-_\s]+/g, ' ');
  }

  function escapeHtml(str) {
    const div = document.createElement('div');
    div.appendChild(document.createTextNode(str));
    return div.innerHTML;
  }

  const modal = document.getElementById('search-modal');
  const input = document.getElementById('search-input');
  const resultsContainer = document.getElementById('search-results');
  const closeButton = document.getElementById('search-close');
  const filterTabs = document.querySelectorAll('#search-modal nav button');

  async function initPagefind() {
    if (pagefind === null) {
      const base = window.__REGISTRY_BASE__ || '/';
      pagefind = await import(base + 'pagefind/pagefind.js');
    }
    return pagefind;
  }

  async function performSearch(query) {
    const pf = await initPagefind();

    if (!query.trim()) {
      return [];
    }

    let search;
    if (currentFilter !== 'all') {
      search = await pf.search(query, { filters: { type: [currentFilter] } });
    } else {
      search = await pf.search(query);
    }

    const results = await Promise.all(search.results.map(r => r.data()));

    return results;
  }

  function renderResults(results, resetSelection) {
    currentResults = results;
    if (resetSelection) {
      selectedIndex = 0;
    }

    if (results.length === 0) {
      resultsContainer.innerHTML = `
        <div class="search-empty">
          <svg fill="none" stroke="currentColor" viewBox="0 0 24 24">
            <path stroke-linecap="round" stroke-linejoin="round" stroke-width="1.5" d="M21 21l-6-6m2-5a7 7 0 11-14 0 7 7 0 0114 0z" />
          </svg>
          <p>No results found</p>
        </div>
      `;
      updateCountsFromResults([]);
      const statusEl = document.getElementById('search-status');
      if (statusEl) {
        statusEl.textContent = 'No results found';
      }
      return;
    }

    const html = results.map((result, index) => {
      const type = result.meta.type || 'provider';
      const name = result.meta.className || result.meta.name || result.meta.title || 'Unknown';
      const providerName = result.meta.providerName || '';
      const description = result.meta.description || result.excerpt;
      const moduleType = result.meta.moduleType || '';
      let icon = type === 'provider' ? 'P' : (moduleType ? (typeIcons[moduleType] || moduleType[0].toUpperCase()) : 'M');
      let resultType = type === 'provider' ? 'provider' : moduleType;
      if (type === 'page') {
        icon = '#';
        resultType = 'page';
      }

      // A provider often matches because of an external service its connections
      // reach (e.g. "anthropic" -> Common AI), not the provider's own name --
      // badge the specific service so that's visible instead of just the
      // provider it lives under.
      let matchedService = '';
      if (type === 'provider' && currentQuery) {
        const normalizedQuery = normalize(currentQuery);
        // Skip the service lookup when the query already matches the
        // provider's own name/id -- otherwise an unrelated service that
        // happens to share the same substring gets badged instead.
        const selfText = normalize(name + ' ' + (result.meta.providerId || ''));
        if (!selfText.includes(normalizedQuery)) {
          const services = (result.meta.externalServices || '').split(',').filter(Boolean);
          matchedService = services.find((service) => {
            const normalizedService = normalize(service);
            return normalizedService.startsWith(normalizedQuery) ||
              normalizedService.includes(' ' + normalizedQuery);
          }) || '';
        }
      }

      return `
        <a href="${escapeHtml(result.url)}" class="${escapeHtml(resultType)}${index === selectedIndex ? ' selected' : ''}" data-index="${index}">
          <span>${escapeHtml(icon)}</span>
          <div>
            <div>
              ${escapeHtml(name)}
              ${moduleType ? `<span class="badge ${escapeHtml(moduleType)}">${escapeHtml(typeLabels[moduleType] || moduleType)}</span>` : ''}
              ${matchedService ? `<span class="badge service">${escapeHtml(matchedService)}</span>` : ''}
            </div>
            <div>
              ${providerName ? `<span><svg width="12" height="12" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 11H5m14 0a2 2 0 012 2v6a2 2 0 01-2 2H5a2 2 0 01-2-2v-6a2 2 0 012-2m14 0V9a2 2 0 00-2-2M5 11V9a2 2 0 012-2m0 0V5a2 2 0 012-2h6a2 2 0 012 2v2M7 7h10" /></svg> ${escapeHtml(providerName)}</span>` : ''}
              ${description ? `<span>${escapeHtml(description)}</span>` : ''}
            </div>
          </div>
          ${index === selectedIndex ? '<svg fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 5l7 7-7 7" /></svg>' : ''}
        </a>
      `;
    }).join('');

    resultsContainer.innerHTML = html;
    updateCountsFromResults(results);
    const statusEl = document.getElementById('search-status');
    if (statusEl) {
      statusEl.textContent = results.length + ' result' + (results.length !== 1 ? 's' : '') + ' found';
    }

    const selected = resultsContainer.querySelector('a.selected');
    if (selected) {
      selected.scrollIntoView({ block: 'nearest' });
    }
  }

  function updateCountsFromResults(results) {
    let providerCount = 0;
    let moduleCount = 0;

    results.forEach(result => {
      const type = result.meta.type || 'provider';
      if (type === 'provider') {
        providerCount++;
      } else if (type === 'module') {
        moduleCount++;
      }
    });

    document.getElementById('provider-count').textContent = providerCount;
    document.getElementById('module-count').textContent = moduleCount;
  }

  async function initializeCounts() {
    const pf = await initPagefind();
    const providerSearch = await pf.search('', { filters: { type: ['provider'] } });
    const moduleSearch = await pf.search('', { filters: { type: ['module'] } });
    document.getElementById('provider-count').textContent = providerSearch.results.length;
    document.getElementById('module-count').textContent = moduleSearch.results.length;
  }

  input.addEventListener('input', async (e) => {
    const query = e.target.value;
    currentQuery = query.trim();
    const thisSearchId = ++searchId;

    if (!query.trim()) {
      resultsContainer.innerHTML = `
        <div class="search-empty">
          <svg fill="none" stroke="currentColor" viewBox="0 0 24 24">
            <path stroke-linecap="round" stroke-linejoin="round" stroke-width="1.5" d="M21 21l-6-6m2-5a7 7 0 11-14 0 7 7 0 0114 0z" />
          </svg>
          <p>Start typing to search...</p>
        </div>
      `;
      currentResults = [];
      trackSearch('', 0);
      const statusEl = document.getElementById('search-status');
      if (statusEl) {
        statusEl.textContent = '';
      }
      return;
    }

    const pf = await initPagefind();

    let search;
    if (currentFilter !== 'all') {
      search = await pf.debouncedSearch(query, { filters: { type: [currentFilter] } }, 150);
    } else {
      search = await pf.debouncedSearch(query, {}, 150);
    }

    if (search !== null && thisSearchId === searchId) {
      const results = await Promise.all(search.results.map(r => r.data()));

      if (thisSearchId === searchId) {
        renderResults(results, true);
        trackSearch(currentQuery, results.length);
      }
    }
  });

  filterTabs.forEach(tab => {
    tab.addEventListener('click', async () => {
      filterTabs.forEach(t => t.classList.remove('active'));
      tab.classList.add('active');
      currentFilter = tab.dataset.filter;

      const query = input.value;
      currentQuery = query.trim();
      if (query.trim()) {
        const results = await performSearch(query);
        renderResults(results, true);
      }
    });
  });

  function openModal() {
    modal.classList.add('active');
    input.value = '';
    input.focus();
    currentQuery = '';
    currentResults = [];
    selectedIndex = 0;
    resultsContainer.innerHTML = `
      <div class="search-empty">
        <svg fill="none" stroke="currentColor" viewBox="0 0 24 24">
          <path stroke-linecap="round" stroke-linejoin="round" stroke-width="1.5" d="M21 21l-6-6m2-5a7 7 0 11-14 0 7 7 0 0114 0z" />
        </svg>
        <p>Start typing to search...</p>
      </div>
    `;

    initializeCounts();
  }

  function closeModal() {
    modal.classList.remove('active');
    input.value = '';
    currentQuery = '';
    currentResults = [];
    selectedIndex = 0;
  }

  document.addEventListener('keydown', (e) => {
    if (!modal.classList.contains('active')) return;

    if (e.key === 'Escape') {
      e.preventDefault();
      closeModal();
    } else if (e.key === 'ArrowDown') {
      e.preventDefault();
      selectedIndex = Math.min(selectedIndex + 1, currentResults.length - 1);
      renderResults(currentResults);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      selectedIndex = Math.max(selectedIndex - 1, 0);
      renderResults(currentResults);
    } else if (e.key === 'Tab') {
      const focusable = modal.querySelectorAll('input, button, a[href]');
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (e.shiftKey) {
        if (document.activeElement === first) {
          e.preventDefault();
          last.focus();
        }
      } else {
        if (document.activeElement === last) {
          e.preventDefault();
          first.focus();
        }
      }
    } else if (e.key === 'Enter' && currentResults.length > 0) {
      e.preventDefault();
      const selected = currentResults[selectedIndex];
      if (selected) {
        closeModal();
        window.location.href = selected.url;
      }
    }
  });

  closeButton.addEventListener('click', closeModal);

  modal.addEventListener('click', (e) => {
    if (e.target === modal) {
      closeModal();
    }
  });

  const searchTrigger = document.getElementById('search-trigger');
  const heroSearch = document.getElementById('hero-search');

  if (searchTrigger) {
    searchTrigger.addEventListener('click', openModal);
  }

  if (heroSearch) {
    heroSearch.addEventListener('click', openModal);
  }

  document.addEventListener('keydown', (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'k') {
      e.preventDefault();
      openModal();
    }
  });
})();
