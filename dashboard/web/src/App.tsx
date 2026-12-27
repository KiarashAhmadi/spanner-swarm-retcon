import { BrowserRouter, Navigate, Route, Routes, useSearchParams } from 'react-router-dom';
import { AppProvider } from './context/AppContext';
import { GlassProvider } from './glass/GlassProvider';
import { ToastProvider } from './components/Toast';
import { Shell } from './components/Shell';
import { OverviewView } from './views/OverviewView';
import { IncidentsView } from './views/IncidentsView';
import { IncidentDetailView } from './views/IncidentDetailView';
import { LineageView } from './views/LineageView';
import { StepsView } from './views/StepsView';
import { StepDetailView } from './views/StepDetailView';
import { TablesView } from './views/TablesView';
import { GovernanceView } from './views/GovernanceView';
import { LensCheckView } from './views/LensCheckView';

function AppRoutes() {
  const [params] = useSearchParams();
  if (params.get('lensCheck') === '1') {
    return <LensCheckView />;
  }
  return (
    <Routes>
      <Route path="/" element={<OverviewView />} />
      <Route path="/incidents" element={<IncidentsView />} />
      <Route path="/incidents/:id" element={<IncidentDetailView />} />
      <Route path="/lineage" element={<LineageView />} />
      <Route path="/steps" element={<StepsView />} />
      <Route path="/steps/:id" element={<StepDetailView />} />
      <Route path="/tables" element={<TablesView />} />
      <Route path="/governance" element={<GovernanceView />} />
      <Route path="/policies" element={<GovernanceView />} />
      <Route path="/alerts" element={<GovernanceView />} />
      <Route path="/actions" element={<GovernanceView />} />
      <Route path="/lens-check" element={<LensCheckView />} />
      <Route path="*" element={<Navigate to="/" replace />} />
    </Routes>
  );
}

export function App() {
  return (
    <BrowserRouter>
      <GlassProvider>
        <ToastProvider>
          <AppProvider>
            <Shell>
              <AppRoutes />
            </Shell>
          </AppProvider>
        </ToastProvider>
      </GlassProvider>
    </BrowserRouter>
  );
}
