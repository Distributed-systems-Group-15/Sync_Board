//import { useState } from 'react'
import './App.css'
import undoImg from './assets/undo.png'
import redoImg from './assets/redo.png'
import drawImg from './assets/pencil.png'
import eraseImg from './assets/eraser.png'
// https://fullstackopen.com/en/
// https://www.geeksforgeeks.org/javascript/build-a-drawing-app-using-javascript/

function undo () {

}
function redo () {

}
function draw () {

}
function erase () {

}
function App() {

  return (
    <>
    <div className="navbar">
    <a className='buttons'>
      <button onClick={undo}>
        <img href={undoImg} alt="undo" width={20}></img>
      </button>
    </a>
    <a className='buttons'>
      <button onClick={redo}>
        <img src={redoImg} alt="redo" width={20}></img>
      </button>
    </a>
    <a className='buttons'>
      <button onClick={draw}>
        <img src={drawImg} alt="draw" width={20}></img>
      </button>
    </a>
    <a className='buttons'>
      <button onClick={erase}>
        <img src={eraseImg} alt="erase" width={20}></img>
      </button>
    </a>
    </div>
        <div className="drawing-board">
            <canvas></canvas>
        </div>
    </>


  )
}
export default App
