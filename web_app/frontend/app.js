const API_BASE_URL = 'http://127.0.0.1:5000/api';
let mainChart;

document.addEventListener('DOMContentLoaded', () => {
    const countrySelector = document.getElementById('countrySelector');
    populateCountrySelector();
    updateDashboard('global');

    countrySelector.addEventListener('change', (event) => {
        updateDashboard(event.target.value);
    });
});

async function updateDashboard(isoCode) {
    const countryName = document.querySelector(`option[value="${isoCode}"]`).textContent;
    document.getElementById('chart-title').textContent = `${countryName} - Daily New Cases`;

    if (isoCode === 'global') {
        const globalData = await fetchData(`${API_BASE_URL}/global_summary`);
        renderMainChart(globalData, 'global_new_cases');
    } else {
        const countryData = await fetchData(`${API_BASE_URL}/country/${isoCode}`);
        renderMainChart(countryData, 'new_cases');
    }
}

async function fetchData(url) {
    try {
        const response = await fetch(url);
        return await response.json();
    } catch (error) {
        console.error("Failed to fetch data:", error);
        return [];
    }
}

async function populateCountrySelector() {
    const countries = await fetchData(`${API_BASE_URL}/countries`);
    const countrySelector = document.getElementById('countrySelector');
    countries.forEach(country => {
        if (country.iso_code && country.location) {
            const option = document.createElement('option');
            option.value = country.iso_code;
            option.textContent = country.location;
            countrySelector.appendChild(option);
        }
    });
}

function renderMainChart(data, dataKey) {
    const ctx = document.getElementById('mainChart').getContext('2d');
    const labels = data.map(item => new Date(item.date.$date).toLocaleDateString());
    const chartData = data.map(item => item[dataKey] || 0);

    if (mainChart) mainChart.destroy();
    mainChart = new Chart(ctx, {
        type: 'line',
        data: {
            labels: labels,
            datasets: [{
                label: 'Daily New Cases',
                data: chartData,
                borderColor: 'rgb(75, 192, 192)',
                tension: 0.1,
                fill: false
            }]
        }
    });
}
