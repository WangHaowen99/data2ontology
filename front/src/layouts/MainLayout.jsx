import React from 'react';
import { Outlet } from 'react-router-dom';
import Sidebar from '../components/Sidebar';
import TopRightActions from '../components/TopRightActions';
import './MainLayout.css';

const MainLayout = () => {
    return (
        <div className="main-layout">
            <Sidebar />
            <div className="content-area">
                <TopRightActions />
                <main>
                    <Outlet />
                </main>
            </div>
        </div>
    );
};

export default MainLayout;
