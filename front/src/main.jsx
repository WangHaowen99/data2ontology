import React from 'react'
import ReactDOM from 'react-dom/client'
import App from './App'
import './App.css'
import 'normalize.css/normalize.css'
import '@blueprintjs/core/lib/css/blueprint.css'
import '@blueprintjs/icons/lib/css/blueprint-icons.css'
import "@blueprintjs/table/lib/css/table.css"
import knowledgeGraphIcon from './icons/knowledge-graph.png'

const syncFaviconWithAccentColor = () => {
    const accent = getComputedStyle(document.documentElement)
        .getPropertyValue('--accent-strong')
        .trim() || '#5DAEFF'

    const image = new Image()
    image.onload = () => {
        const size = 64
        const canvas = document.createElement('canvas')
        canvas.width = size
        canvas.height = size
        const ctx = canvas.getContext('2d')
        if (!ctx) return

        ctx.clearRect(0, 0, size, size)
        ctx.fillStyle = accent
        ctx.fillRect(0, 0, size, size)
        ctx.globalCompositeOperation = 'destination-in'
        ctx.drawImage(image, 0, 0, size, size)
        ctx.globalCompositeOperation = 'source-over'

        let favicon = document.querySelector("link[rel='icon']")
        if (!favicon) {
            favicon = document.createElement('link')
            favicon.setAttribute('rel', 'icon')
            document.head.appendChild(favicon)
        }
        favicon.setAttribute('type', 'image/png')
        favicon.setAttribute('href', canvas.toDataURL('image/png'))
    }
    image.src = knowledgeGraphIcon
}

syncFaviconWithAccentColor()

ReactDOM.createRoot(document.getElementById('root')).render(
    <React.StrictMode>
        <App />
    </React.StrictMode>,
)
