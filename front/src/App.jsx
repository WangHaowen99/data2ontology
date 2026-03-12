import { BrowserRouter as Router, Routes, Route, Navigate } from 'react-router-dom'
import { AuthProvider, useAuth } from './utils/AuthContext'
import MainLayout from './layouts/MainLayout'
import LoginPage from './pages/LoginPage'
import DataImport from './pages/DataImport'
import OntologyModeling from './pages/OntologyModeling'
import OntologyInstantiation from './pages/OntologyInstantiation'
import CompetencyDefinition from './pages/CompetencyDefinition'
import DataLogic from './pages/DataLogic'
import RagKnowledgeBase from './pages/RagKnowledgeBase'

function ProtectedRoute({ children }) {
    const { token, loading } = useAuth();
    if (loading) {
        return (
            <div style={{
                display: 'flex', alignItems: 'center', justifyContent: 'center',
                height: '100vh', background: '#1a1a2e', color: '#888', fontSize: '14px'
            }}>
                加载中...
            </div>
        );
    }
    if (!token) {
        return <Navigate to="/login" replace />;
    }
    return children;
}

function App() {
    return (
        <AuthProvider>
            <Router>
                <Routes>
                    <Route path="/login" element={<LoginPage />} />
                    <Route path="/" element={
                        <ProtectedRoute>
                            <MainLayout />
                        </ProtectedRoute>
                    }>
                        <Route path="data-import" element={<DataImport landingMode="import" />} />
                        <Route path="data-selection" element={<DataImport landingMode="selection" />} />
                        <Route path="import-selection" element={<Navigate to="/data-import" replace />} />
                        <Route path="import-fusion" element={<Navigate to="/data-import" replace />} />
                        <Route path="competency" element={<CompetencyDefinition />} />
                        <Route path="data-logic" element={<DataLogic />} />
                        <Route path="rag" element={<RagKnowledgeBase />} />
                        <Route path="modeling" element={<OntologyModeling />} />
                        <Route path="instantiation" element={<OntologyInstantiation />} />
                        <Route index element={<Navigate to="/data-import" replace />} />
                    </Route>
                </Routes>
            </Router>
        </AuthProvider>
    )
}

export default App
